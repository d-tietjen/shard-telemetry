//! Status shares authenticated tenant, query admission, physical ownership and response controls.

use super::*;
use crate::{decode_native_provider_status_request, encode_native_provider_status_response};

pub(super) async fn dispatch_provider_status(
    header: NativeFrameHeader,
    payload: Vec<u8>,
    store: Arc<DurableTelemetryStore>,
    config: &NativeServerConfig,
    read: Option<&BudgetedNativeRead>,
) -> NativeFrame {
    let Some(runtime) = config.production.as_ref() else {
        return error_frame(
            header,
            NativeStatus::Unavailable,
            "native status requires production authentication and query controls",
        );
    };
    let request = match decode_native_provider_status_request(&payload) {
        Ok(request) => request,
        Err(error) => return error_frame(header, NativeStatus::BadRequest, &error.to_string()),
    };
    if request.tenant != runtime.tenant() {
        return error_frame(
            header,
            NativeStatus::Unauthorized,
            "native status tenant does not match the authenticated tenant",
        );
    }
    drop(payload);
    let permit = match query_permit(header, config, read) {
        Ok(permit) => permit,
        Err(frame) => return frame,
    };
    let query_timeout = read.map_or_else(
        || runtime.query_timeout(),
        |read| {
            read.admission
                .deadline()
                .saturating_duration_since(std::time::Instant::now())
        },
    );
    let work = move || {
        store
            .local_provider_status_with_budget(&request, query_timeout)
            .and_then(|response| {
                encode_native_provider_status_response(&response)
                    .map_err(|error| LokiApiError::internal(error.to_string()))
            })
    };
    let messages = QueryWorkerMessages {
        timeout: "native status deadline exceeded",
        worker: "native status",
    };
    match execute_query_worker(header, config, read, permit, messages, work).await {
        Ok(encoded) => query_ok_frame(header, encoded, config),
        Err(frame) => frame,
    }
}
