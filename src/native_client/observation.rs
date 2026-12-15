//! Optional counts at the TCP stream boundary, including partial and cancelled frames.
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::ShardTelemetryClient;

/// Client operation that initiated one exchange.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeExchangeKind {
    /// Initial or replacement connection authentication.
    Authentication,
    /// Ordinary request, including a server capability check.
    Request,
    /// Capability negotiation before a log transfer or retransmission.
    LogNegotiation,
    /// An individual partition slice.
    LogSlice {
        /// True for the one permitted retransmission of the outstanding slice.
        retry: bool,
    },
}

/// Redacted application frame traffic. Socket byte counts exclude TCP overhead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeExchange {
    /// Purpose of the attempt.
    pub kind: NativeExchangeKind,
    /// Bytes accepted by the socket, including any partial header or payload.
    pub sent_bytes: u64,
    /// Bytes actually read from the socket, including any partial response.
    pub received_bytes: u64,
    /// Exchange failed, timed out or was cancelled. A successful frame still
    /// requires the caller's acknowledgement and application-level checks.
    pub failed: bool,
}

/// Opt-in synchronous listener. Keep callbacks bounded, non-panicking and
/// independent of the client. They run while its connection is leased.
pub trait NativeExchangeObserver: std::fmt::Debug + Send + Sync {
    /// Receives one outcome per attempted frame exchange in connection order.
    fn observe(&self, exchange: NativeExchange);
}

impl ShardTelemetryClient {
    /// Observe completed and interrupted frame exchanges on this client.
    /// Connection failures before the first frame produce no exchange.
    #[must_use]
    pub fn with_exchange_observer(mut self, observer: Arc<dyn NativeExchangeObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    pub(super) fn observe<'a, T>(
        &'a self,
        stream: &'a mut T,
        kind: NativeExchangeKind,
    ) -> Attempt<'a, T> {
        Attempt {
            stream,
            observer: self.observer.as_deref(),
            event: NativeExchange {
                kind,
                sent_bytes: 0,
                received_bytes: 0,
                failed: true,
            },
        }
    }
}

pub(super) struct Attempt<'a, T> {
    stream: &'a mut T,
    observer: Option<&'a dyn NativeExchangeObserver>,
    event: NativeExchange,
}

impl<T> Attempt<'_, T> {
    pub(super) fn finish(mut self, success: bool) {
        self.event.failed = !success;
    }
}

impl<T> Drop for Attempt<'_, T> {
    fn drop(&mut self) {
        if let Some(observer) = self.observer {
            observer.observe(self.event);
        }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for Attempt<'_, T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.observer.is_none() {
            return Pin::new(&mut *self.stream).poll_read(cx, buf);
        }
        let before = buf.remaining();
        let result = Pin::new(&mut *self.stream).poll_read(cx, buf);
        self.event.received_bytes += (before - buf.remaining()) as u64;
        result
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Attempt<'_, T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut *self.stream).poll_write(cx, buf);
        if self.observer.is_some()
            && let Poll::Ready(Ok(n)) = result
        {
            self.event.sent_bytes += n as u64;
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

    use super::*;
    use crate::NativeClientConfig;

    #[derive(Default, Debug)]
    struct Capture(Mutex<Vec<NativeExchange>>);

    impl NativeExchangeObserver for Capture {
        fn observe(&self, event: NativeExchange) {
            self.0.lock().expect("test capture").push(event);
        }
    }

    #[tokio::test]
    async fn inactive_client_forwards_io_without_counting_bytes() {
        let client = ShardTelemetryClient::new(NativeClientConfig::new(
            "127.0.0.1:1".parse().expect("loopback"),
        ))
        .expect("client");
        let (mut stream, mut peer) = duplex(4);
        let mut attempt = client.observe(&mut stream, NativeExchangeKind::Request);
        attempt.write_all(b"send").await.expect("send");
        let mut message = [0; 4];
        peer.read_exact(&mut message).await.expect("peer read");
        assert_eq!(&message, b"send");
        peer.write_all(b"recv").await.expect("peer write");
        attempt.read_exact(&mut message).await.expect("receive");
        assert_eq!(&message, b"recv");
        assert_eq!(
            (attempt.event.sent_bytes, attempt.event.received_bytes),
            (0, 0)
        );
    }

    #[tokio::test]
    async fn cancellation_and_truncated_reply_keep_only_transferred_bytes() {
        let capture = Arc::new(Capture::default());
        let client = ShardTelemetryClient::new(NativeClientConfig::new(
            "127.0.0.1:1".parse().expect("loopback"),
        ))
        .expect("client")
        .with_exchange_observer(capture.clone());
        let (mut stream, mut peer) = duplex(3);
        {
            let mut attempt = client.observe(&mut stream, NativeExchangeKind::Request);
            // First poll fills the three-byte socket and then waits. Drop
            // the future before its next write, as a deadline would.
            tokio::select! {
                biased;
                _ = attempt.write_all(&[0; 20]) => panic!("capacity exceeded"),
                () = std::future::ready(()) => {}
            }
        }
        peer.write_all(&[0; 2]).await.expect("short reply");
        peer.shutdown().await.expect("close reply");
        let mut attempt = client.observe(&mut stream, NativeExchangeKind::Authentication);
        assert!(attempt.read_exact(&mut [0; 8]).await.is_err());
        drop(attempt);
        let events = capture.0.lock().expect("test capture");
        assert_eq!(events.len(), 2);
        assert_eq!((events[0].sent_bytes, events[0].received_bytes), (3, 0));
        assert_eq!((events[1].sent_bytes, events[1].received_bytes), (0, 2));
        assert!(events.iter().all(|event| event.failed));
    }
}
