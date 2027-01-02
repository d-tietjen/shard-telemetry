//! Track the committing attempts inside an object writer's provider retries.
//! A logical success may still have a previous attempt in flight. Neither a
//! dropped response nor a successful retry settles that earlier request.
use object_store::ClientOptions;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService, ReqwestConnector,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

tokio::task_local! {
    static ACTIVE: Arc<Attempts>;
}

#[derive(Default)]
pub(super) struct Attempts {
    pending: AtomicUsize,
    successful: AtomicUsize,
}

pub(crate) fn measure<T>(put: impl FnOnce() -> T) -> (T, usize, bool) {
    let state = Arc::new(Attempts::default());
    let result = ACTIVE.sync_scope(state.clone(), put);
    (
        result,
        state.pending.load(Ordering::Relaxed),
        state.successful.load(Ordering::Relaxed) != 0,
    )
}

pub(super) fn active() -> Option<Arc<Attempts>> {
    ACTIVE.try_with(Arc::clone).ok()
}

pub(super) async fn dispatch<F: Future>(state: Option<Arc<Attempts>>, operation: F) -> F::Output {
    match state {
        Some(state) => ACTIVE.scope(state, operation).await,
        None => operation.await,
    }
}

// A multipart HTTP 200 can carry an error. Wait for SDK validation.
pub(super) fn multipart_committed() {
    if let Some(state) = active() {
        state.successful.fetch_add(1, Ordering::Relaxed);
        let _ = state
            .pending
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1));
    }
}

#[derive(Debug)]
pub(super) struct Connector;

impl HttpConnector for Connector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Client(
            ReqwestConnector::default().connect(options)?,
        )))
    }
}

#[derive(Debug)]
struct Client(HttpClient);

#[tonic::async_trait]
impl HttpService for Client {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let Some(state) = active() else {
            return self.0.execute(request).await;
        };
        let create = request.method().as_str() == "PUT"
            && request
                .headers()
                .get("if-none-match")
                .is_some_and(|v| v == "*");
        let complete = request.method().as_str() == "POST"
            && request
                .uri()
                .query()
                .is_some_and(|q| q.split('&').any(|field| field.starts_with("uploadId=")));
        if !create && !complete {
            return self.0.execute(request).await;
        }
        state.pending.fetch_add(1, Ordering::Relaxed);
        let result = self.0.execute(request).await;
        if let Ok(response) = &result {
            if create && response.status().is_success() {
                state.successful.fetch_add(1, Ordering::Relaxed);
                state.pending.fetch_sub(1, Ordering::Relaxed);
            } else if matches!(
                response.status().as_u16(),
                400 | 401 | 403 | 404 | 405 | 409 | 412 | 413 | 422
            ) {
                // Definitive rejection of this attempt only. Leave other
                // requests, 5xx, cancellations and timeouts outstanding.
                state.pending.fetch_sub(1, Ordering::Relaxed);
            }
        }
        result
    }
}
