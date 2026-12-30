//! Keep the writer's immutable frame allocations through the last HTTP retry.
//! No blocking file reader, reader queue, or contiguous pack buffer is needed.

use super::*;

pub(super) enum MultipartSource {
    File(PathBuf),
    Sealed(Vec<Bytes>),
}

pub(super) struct Body {
    pub(super) payload: PutPayload,
    pub(super) released: Option<oneshot::Receiver<()>>,
}

impl From<Bytes> for Body {
    fn from(bytes: Bytes) -> Self {
        Self {
            payload: bytes.into(),
            released: None,
        }
    }
}

struct Fragment {
    bytes: Bytes,
    _flight: Arc<Flight>,
}

// A response can precede disposal of the final transport handle. Keep a
// single lane reference per request even when it spans many frames.
struct Flight {
    _lane: Arc<PublicationReservation>,
    _completion: oneshot::Sender<()>,
}

impl AsRef<[u8]> for Fragment {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Body {
    fn sealed(chunks: impl Iterator<Item = Bytes>, lane: &Arc<PublicationReservation>) -> Self {
        let (complete, released) = oneshot::channel();
        let flight = Arc::new(Flight {
            _lane: Arc::clone(lane),
            _completion: complete,
        });
        let payload = chunks
            .map(|bytes| {
                Bytes::from_owner(Fragment {
                    bytes,
                    _flight: Arc::clone(&flight),
                })
            })
            .collect();
        Self {
            payload,
            released: Some(released),
        }
    }
}

impl S3ObjectStore {
    pub(crate) fn put_chunks(
        &self,
        key: &str,
        chunks: Vec<Bytes>,
        expected: &ObjectMetadata,
    ) -> TelemetryResult<ObjectMetadata> {
        let path = self.object_path(key)?;
        let lane = self.reserve_publication(PublicationRequest::File)?.ok_or(
            TelemetryError::InvalidConfig("sealed upload requires a transfer lane"),
        )?;
        if expected.bytes <= lane.file_limit() as u64 {
            let body = Body::sealed(chunks.into_iter(), &lane);
            return self.put_immutable(
                key,
                path,
                body,
                expected.content_digest.clone(),
                Some(lane),
            );
        }
        self.put_large(
            key,
            path,
            MultipartSource::Sealed(chunks),
            expected.clone(),
            Some(lane),
        )
    }
}

// Split at the transport boundary even when it falls inside a frame.
// Bytes::split_to returns a view of the original allocation.
fn part(chunks: &mut [Bytes], lane: &Arc<PublicationReservation>) -> (Body, usize) {
    let mut left = MULTIPART_CHUNK_BYTES;
    let mut consumed = 0;
    let body = Body::sealed(
        chunks.iter_mut().map_while(|chunk| {
            if left == 0 {
                return None;
            }
            let n = left.min(chunk.len());
            left -= n;
            if n == chunk.len() {
                consumed += 1;
                Some(std::mem::take(chunk))
            } else {
                Some(chunk.split_to(n))
            }
        }),
        lane,
    );
    (body, consumed)
}

pub(super) async fn send_parts(
    upload: &mut dyn object_store::MultipartUpload,
    mut chunks: Vec<Bytes>,
    lane: Option<&Arc<PublicationReservation>>,
    key: &str,
) -> TelemetryResult<()> {
    let lane = lane.ok_or(TelemetryError::InvalidConfig("missing sealed upload lane"))?;
    let mut remaining = chunks.as_mut_slice();
    while !remaining.is_empty() {
        let (body, consumed) = part(remaining, lane);
        let result = provider!(MultipartPart, upload.put_part(body.payload)).await;
        if let Some(released) = body.released {
            let _ = released.await;
        }
        result.map_err(|error| cloud_error("upload multipart part", key, error))?;
        remaining = &mut remaining[consumed..];
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn held_retry_slice_pins_the_original_address_and_refuses_a_second_upload() {
        let width = MULTIPART_CHUNK_BYTES;
        let mut budget = PublicationBudget::new(
            S3ObjectStorePublicationLimits {
                max_upload_bytes: S3ObjectStorePublicationLimits::MIN_UPLOAD_BYTES,
                max_concurrent_uploads: 1,
            },
            std::time::Duration::from_millis(2),
        )
        .expect("capacity");
        budget.restrict_transfers(1, width).expect("one lane");
        let budget = Arc::new(budget);
        let lane = budget.reserve(PublicationRequest::File).expect("first");
        let mut chunks = [Bytes::from(vec![1; 127]), Bytes::from(vec![2; width])];
        let addresses = chunks.each_ref().map(|chunk| chunk.as_ptr());
        let (first, consumed) = part(&mut chunks, &lane);
        assert_eq!(consumed, 1);
        let mut released = first.released.expect("completion");
        let retry = first.payload.clone();
        drop(first.payload);
        assert_eq!(retry.as_ref().len(), 2);
        assert_eq!(retry.as_ref()[0].as_ptr(), addresses[0]);
        assert_eq!(retry.as_ref()[1].as_ptr(), addresses[1]);
        assert_eq!(chunks[1].len(), 127);
        assert_eq!(chunks[1].as_ptr(), addresses[1].wrapping_add(width - 127));
        let held = retry.as_ref()[0].clone();
        drop(retry);
        drop(lane);
        assert!(matches!(
            released.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(budget.snapshot(), (width, 1, width));
        assert!(matches!(
            budget.reserve(PublicationRequest::File),
            Err(TelemetryError::ObjectStoreUnavailable(_))
        ));
        drop(held);
        assert!(matches!(
            released.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
        assert_eq!(budget.snapshot(), (0, 0, width));
        drop(budget.reserve(PublicationRequest::File).expect("reusable"));
        eprintln!(
            "retry at original addresses, next upload refused until the last fragment dropped"
        );
    }
}
