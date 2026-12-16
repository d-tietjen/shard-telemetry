//! Optional HTTP/1 sender with socket progress counters. Reqwest's sealed
//! connector cannot expose partial reads and writes to this adapter.
use std::cell::Cell;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1::{Builder, SendRequest};
use hyper::{Request, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio_util::io::{InspectReader, InspectWriter};

use super::{Wire, capture::Recorder, check_receipt};
use crate::Result;

const LIMIT: usize = 64 << 10;

#[derive(Default)]
struct Counts {
    sent: AtomicU64,
    received: AtomicU64,
}

struct Connection {
    tx: SendRequest<Full<Bytes>>,
    driver: JoinHandle<std::result::Result<(), hyper::Error>>,
    counts: Arc<Counts>,
}

impl Connection {
    async fn open(address: SocketAddr, counts: Arc<Counts>) -> Result<Self> {
        let socket = TcpStream::connect(address).await?;
        socket.set_nodelay(true)?;
        Self::handshake(socket, counts).await
    }

    async fn handshake(
        socket: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
        counts: Arc<Counts>,
    ) -> Result<Self> {
        let rx = counts.clone();
        let tx = counts.clone();
        let read = InspectReader::new(socket, move |part| {
            rx.received.fetch_add(part.len() as u64, Ordering::Relaxed);
        });
        let stream = InspectWriter::new(read, move |part| {
            tx.sent.fetch_add(part.len() as u64, Ordering::Relaxed);
        });
        let (tx, connection) = Builder::new()
            .max_buf_size(LIMIT)
            .writev(true)
            .handshake(TokioIo::new(stream))
            .await?;
        Ok(Self {
            tx,
            driver: tokio::spawn(connection),
            counts,
        })
    }

    async fn exchange(
        &mut self,
        request: Request<Full<Bytes>>,
        expected: StatusCode,
    ) -> Result<usize> {
        self.tx.ready().await?;
        let response = self.tx.send_request(request).await?;
        if response.status() != expected {
            return Err(format!("receiver failed with HTTP {}", response.status()).into());
        }
        let mut incoming = response.into_body();
        let mut body = Vec::new();
        while let Some(frame) = incoming.frame().await {
            if let Ok(data) = frame?.into_data() {
                if data.len() > LIMIT - body.len() {
                    return Err("OTLP response exceeds 64 KiB".into());
                }
                body.extend_from_slice(&data);
            }
        }
        if expected == StatusCode::OK {
            check_receipt(&body)?;
        }
        Ok(body.len())
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

pub(super) struct Http {
    pub(super) recorder: Arc<Recorder>,
    // One in-flight POST on a current-thread runtime. The final flush uses
    // a separate port and never borrows the payload connection.
    idle: Cell<Option<Connection>>,
}

impl Http {
    pub(super) fn new(path: &Path) -> Result<Self> {
        Ok(Self {
            recorder: Arc::new(Recorder::new(path)?),
            idle: Cell::new(None),
        })
    }

    pub(super) async fn post(
        &self,
        wire: &Wire,
        url: &str,
        payload: Vec<u8>,
        expected: StatusCode,
    ) -> Result<usize> {
        let endpoint: Uri = url.parse()?;
        let host = endpoint
            .authority()
            .ok_or("missing loopback endpoint")?
            .as_str();
        let address: SocketAddr = host.parse()?;
        if !address.ip().is_loopback() {
            return Err("expected a loopback endpoint".into());
        }
        let size = payload.len();
        let data = expected == StatusCode::OK;
        let request = Request::post(endpoint.path())
            .header("Host", host)
            .header("Accept", "*/*")
            .header("Authorization", format!("Bearer {}", wire.token))
            .header("X-Scope-OrgID", &wire.tenant)
            .header("Content-Type", "application/x-protobuf")
            .body(Full::new(Bytes::from(payload)))?;

        let mut connection = self.idle.take().filter(|c| data && !c.tx.is_closed());
        let counts = connection
            .as_ref()
            .map(|c| c.counts.clone())
            .unwrap_or_default();
        let transfer = async {
            let mut conn = match connection.take() {
                Some(conn) => conn,
                None => Connection::open(address, counts.clone()).await?,
            };
            let response = conn.exchange(request, expected).await?;
            if data {
                self.idle.set(Some(conn));
            }
            Ok(response)
        };
        let result: Result<usize> = tokio::time::timeout(wire.timeout, transfer)
            .await
            .unwrap_or_else(|_| Err("HTTP exchange timed out".into()));
        self.recorder.http(
            data,
            counts.sent.swap(0, Ordering::Relaxed),
            counts.received.swap(0, Ordering::Relaxed),
            result.as_ref().ok().map(|&received| (size, received)),
        );
        result
    }
}

#[cfg(test)]
#[test]
fn interrupted_http_write_counts_the_prefix_accepted_by_the_stream() -> Result<()> {
    use tokio::io::{AsyncReadExt, duplex};

    crate::config::runtime()?.block_on(async {
        let (stream, mut peer) = duplex(3);
        let counts = Arc::new(Counts::default());
        let mut conn = Connection::handshake(stream, counts.clone()).await?;
        let request = Request::post("/")
            .header("Host", "localhost")
            .body(Full::new(Bytes::from_static(b"example")))?;
        // Close the receiver as soon as it drains the initial three bytes.
        // The current-thread runtime cannot resume the writer in between.
        let receiver = tokio::spawn(async move { peer.read_exact(&mut [0; 3]).await });
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            conn.exchange(request, StatusCode::OK),
        )
        .await?;
        assert!(result.is_err());
        assert_eq!(receiver.await??, 3);
        assert_eq!(counts.sent.load(Ordering::Relaxed), 3);
        assert_eq!(counts.received.load(Ordering::Relaxed), 0);
        Ok(())
    })
}
