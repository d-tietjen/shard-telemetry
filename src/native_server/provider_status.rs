//! Status shares authenticated tenant, query admission, physical ownership and response controls.

use super::*;
use crate::decode_native_provider_status_request;
use crate::provider_status::{
    encode_native_provider_status_response_with_limit, native_provider_status_response_bytes,
};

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
    let maximum = read.map(BudgetedNativeRead::response_payload_limit);
    if maximum.is_some_and(|maximum| native_provider_status_response_bytes(&request) > maximum) {
        return encoding_error_frame(header, NativeResponseEncodingError::Capacity);
    }
    let query_timeout = read.map_or_else(
        || runtime.query_timeout(),
        |read| {
            read.admission
                .deadline()
                .saturating_duration_since(std::time::Instant::now())
        },
    );
    let work = move || {
        let response = store
            .local_provider_status_with_budget(&request, query_timeout)
            .map_err(|error| store_error_frame(header, error))?;
        encode_native_provider_status_response_with_limit(&response, maximum)
            .map_err(|error| encoding_error_frame(header, error))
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
