//! One live delimiter listing per cold catalog scope. Never enumerate payload
//! objects, retain names across opens or use a listing for writer ownership.

use object_store::ClientOptions;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
    ReqwestConnector,
};
use object_store::list::{PaginatedListOptions, PaginatedListStore};

use super::*;

const MAX_KEYS: usize = 16;
const MAX_PAGES: usize = 8;
const MAX_TOKEN: usize = 4096;
const MAX_BODY: usize = 32 << 10;

/// Marks only our ListObjectsV2 requests. The SDK may also use this connector
/// for ordinary reads and unrelated account or session traffic.
#[derive(Clone, Copy)]
pub(super) struct Page;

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
        let catalog_page = request.extensions().get::<Page>().is_some();
        let response = self.0.execute(request).await?;
        if catalog_page {
            bounded_page(response).await
        } else {
            Ok(response)
        }
    }
}

// The SDK exposes common prefixes and NextContinuationToken, but drops the
// echoed prefix, KeyCount and IsTruncated. A missing token on a truncated
// response must never be mistaken for proof that the remaining keys are absent.
#[derive(Deserialize)]
enum Listing {
    ListBucketResult(Envelope),
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Envelope {
    prefix: String,
    delimiter: String,
    key_count: usize,
    max_keys: usize,
    is_truncated: bool,
    continuation_token: Option<String>,
    start_after: Option<String>,
    // Count elements before the SDK allocates a Vec of paths. IgnoredAny is
    // zero-sized, so these checks do not allocate a second set of names.
    #[serde(default)]
    common_prefixes: Vec<serde::de::IgnoredAny>,
    #[serde(default)]
    contents: Vec<serde::de::IgnoredAny>,
}

pub(super) async fn bounded_page(response: HttpResponse) -> Result<HttpResponse, HttpError> {
    let (mut parts, body) = response.into_parts();
    // Apply a hard limit even to chunked responses, before the SDK collects
    // the XML. An endpoint can return more bytes than MaxKeys would suggest.
    let invalid = || {
        HttpError::new(
            HttpErrorKind::Decode,
            std::io::Error::other("invalid or oversized catalog listing"),
        )
    };
    let mut stream = body.bytes_stream();
    let first = stream.try_next().await?.unwrap_or_default();
    if first.len() > MAX_BODY {
        return Err(invalid());
    }
    // Preserve the provider allocation on the usual single-frame response.
    let mut fragments = None;
    while let Some(chunk) = stream.try_next().await? {
        let bytes = fragments.get_or_insert_with(|| {
            let mut bytes = Vec::with_capacity(MAX_BODY);
            bytes.extend_from_slice(&first);
            bytes
        });
        if chunk.len() > MAX_BODY - bytes.len() {
            return Err(invalid());
        }
        bytes.extend_from_slice(&chunk);
    }
    let bytes = fragments.map_or(first, Bytes::from);
    if parts.status == 200 {
        let Listing::ListBucketResult(envelope) = quick_xml::de::from_reader(bytes.as_ref())
            .map_err(|error| HttpError::new(HttpErrorKind::Decode, error))?;
        if envelope.max_keys != MAX_KEYS
            // We never supply StartAfter. A shifted range is not proof that
            // partitions before its first key were empty.
            || envelope.start_after.as_deref().is_some_and(|s| !s.is_empty())
            || envelope.key_count > MAX_KEYS
            || envelope.key_count != envelope.common_prefixes.len()
            || !envelope.contents.is_empty()
        {
            return Err(invalid());
        }
        parts.extensions.insert(envelope);
    }
    Ok(HttpResponse::from_parts(parts, bytes.into()))
}

impl S3ObjectStore {
    // Below this size even a completely empty scope saves too few HEADs
    // to justify issuing a LIST at typical object-store request prices.
    pub(crate) const MIN_DISCOVERY_PARTITIONS: u32 = 8;
    pub(crate) const DISCOVERY_PAGE_BYTES: u64 = MAX_BODY as u64;
    // One page, SDK decode and path copies, envelope, tokens and prefix.
    pub(crate) const DISCOVERY_SCRATCH: usize = 8 * MAX_BODY;

    /// Returns the number of logical LIST calls and a fixed partition mask.
    /// None requires exact probes. Dispatch, admission and cancellation errors
    /// propagate even when the provider itself does not support listing.
    pub(crate) fn catalog_partitions(&self, topic: &str) -> TelemetryResult<(usize, Option<u128>)> {
        let prefix = format!("{}/", self.object_path(topic)?);
        self.execute_read(move |store| {
            Box::pin(async move {
                let mut requests = 0;
                let first = sweep(&store, &prefix, &mut requests).await;
                // Pages are individually consistent, not one atomic snapshot.
                // Verify a multi-page result from the beginning. If a prefix
                // appeared behind the cursor, fall back to exact keys.
                let mask = if requests > 1
                    && first.is_some()
                    && sweep(&store, &prefix, &mut requests).await != first
                {
                    None
                } else {
                    first
                };
                Ok((requests, mask))
            })
        })
    }
}

async fn sweep(store: &AmazonS3, prefix: &str, calls: &mut usize) -> Option<u128> {
    let mut mask = 0;
    let mut token = None;
    for _ in 0..MAX_PAGES {
        let mut options = PaginatedListOptions {
            delimiter: Some("/".into()),
            max_keys: Some(MAX_KEYS),
            page_token: token.clone(),
            ..Default::default()
        };
        options.extensions.insert(Page);
        *calls += 1;
        let page = provider!(List, store.list_paginated(Some(prefix), options))
            .await
            .ok()?;
        let envelope = page.result.extensions.get::<Envelope>()?;
        if envelope.prefix != prefix
            || envelope.delimiter != "/"
            || envelope.key_count != page.result.common_prefixes.len()
            || !page.result.objects.is_empty()
            || envelope.is_truncated != page.page_token.is_some()
            || envelope.continuation_token != token
        {
            return None;
        }
        for path in page.result.common_prefixes {
            let id = path
                .as_ref()
                .strip_prefix(prefix)?
                .strip_prefix("partition-")?;
            if !id.as_bytes().iter().all(u8::is_ascii_digit)
                || (id.len() > 1 && id.starts_with('0'))
            {
                return None;
            }
            let bit = 1u128.checked_shl(id.parse().ok()?)?;
            if mask & bit != 0 {
                return None;
            }
            mask |= bit;
        }
        let Some(next) = page.page_token else {
            return Some(mask);
        };
        if envelope.key_count == 0
            || next.is_empty()
            || next.len() > MAX_TOKEN
            || token.as_ref() == Some(&next)
        {
            return None;
        }
        token = Some(next);
    }
    None
}
