//! Interrupts a bounded analytics response blocked on the standalone socket.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use axum::Router;
use axum::extract::connect_info::Connected;
use axum::serve::{IncomingStream, Listener};
use futures_util::task::AtomicWaker;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};

#[derive(Clone, Default)]
pub(crate) struct QueryConnection(Arc<ConnectionDeadline>);

#[derive(Default)]
struct ConnectionDeadline {
    expired: AtomicBool,
    waker: AtomicWaker,
}

impl QueryConnection {
    pub(crate) fn is_expired(&self) -> bool {
        self.0.expired.load(Ordering::Acquire)
    }

    pub(crate) fn expire(&self) {
        self.0.expired.store(true, Ordering::Release);
        self.0.waker.wake();
    }

    fn poll_io<T>(
        &self,
        cx: &mut Context<'_>,
        poll_socket: impl FnOnce(&mut Context<'_>) -> Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        let error = || io::Error::new(io::ErrorKind::TimedOut, "query deadline exceeded");
        if self.is_expired() {
            return Poll::Ready(Err(error()));
        }
        let result = poll_socket(cx);
        if result.is_pending() {
            self.0.waker.register(cx.waker());
            if self.is_expired() {
                return Poll::Ready(Err(error()));
            }
        }
        result
    }
}

struct QuerySocket {
    socket: TcpStream,
    connection: QueryConnection,
}

impl AsyncRead for QuerySocket {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let socket = self.get_mut();
        socket
            .connection
            .poll_io(cx, |cx| Pin::new(&mut socket.socket).poll_read(cx, buf))
    }
}

impl AsyncWrite for QuerySocket {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let socket = self.get_mut();
        socket
            .connection
            .poll_io(cx, |cx| Pin::new(&mut socket.socket).poll_write(cx, buf))
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let socket = self.get_mut();
        socket.connection.poll_io(cx, |cx| {
            Pin::new(&mut socket.socket).poll_write_vectored(cx, bufs)
        })
    }

    fn is_write_vectored(&self) -> bool {
        self.socket.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let socket = self.get_mut();
        socket
            .connection
            .poll_io(cx, |cx| Pin::new(&mut socket.socket).poll_flush(cx))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().socket).poll_shutdown(cx)
    }
}

struct QueryListener(TcpListener);

impl Listener for QueryListener {
    type Io = QuerySocket;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let (socket, address) = Listener::accept(&mut self.0).await;
        let _ = socket.set_nodelay(true);
        (
            QuerySocket {
                socket,
                connection: QueryConnection::default(),
            },
            address,
        )
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.0.local_addr()
    }
}

impl Connected<IncomingStream<'_, QueryListener>> for QueryConnection {
    fn connect_info(stream: IncomingStream<'_, QueryListener>) -> Self {
        stream.io().connection.clone()
    }
}

/// Serves the standalone HTTP router with bounded analytics connection deadlines.
#[doc(hidden)]
pub async fn serve_bounded_query_http(
    listener: TcpListener,
    router: Router,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    axum::serve(
        QueryListener(listener),
        router.into_make_service_with_connect_info::<QueryConnection>(),
    )
    .with_graceful_shutdown(shutdown)
    .await
}
