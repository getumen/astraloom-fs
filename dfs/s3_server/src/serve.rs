//! The listener, with limits on what somebody who has not signed anything can
//! hold: a number of connections, and a time to send the head of a request.

use axum::body::{Body, Bytes, HttpBody};
use axum::extract::Request;
use axum::middleware::{self, AddExtension, Next};
use axum::response::Response;
use axum::{Extension, Router};
use axum_server::accept::{Accept, DefaultAcceptor};
use axum_server::tls_rustls::{RustlsAcceptor, RustlsConfig};
use axum_server::Handle;
use http_body::{Frame, SizeHint};
use std::future::Future;
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, Sleep};
use tower::Layer;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub connections: usize,
    /// How long a connection may be there without a request whose head has
    /// arrived: before the first one and between two.
    pub idle: Duration,
}

/// A write of this many bytes is part of an answer. Frames that somebody who
/// sends no request can ask for (HTTP/2 pings) are smaller.
const ANSWER: usize = 1024;

/// What a connection is doing.
struct State {
    requests: usize,
    idle_since: Instant,
    reader: Option<Waker>,
}

#[derive(Clone)]
struct Activity(Arc<Mutex<State>>);

impl Activity {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(State {
            requests: 0,
            idle_since: Instant::now(),
            reader: None,
        })))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn request(&self) -> InFlight {
        self.state().requests += 1;
        InFlight(self.clone())
    }
}

/// A request from its head to the end of its answer.
struct InFlight(Activity);

impl Drop for InFlight {
    fn drop(&mut self) {
        let reader = {
            let mut state = self.0.state();
            state.requests -= 1;
            state.idle_since = Instant::now();
            state.reader.take()
        };
        // It has to look at the time from now on.
        if let Some(reader) = reader {
            reader.wake();
        }
    }
}

/// A stream that fails to be read once its connection was idle for too long.
struct Watched<S> {
    inner: S,
    activity: Activity,
    idle: Duration,
    timer: Pin<Box<Sleep>>,
}

impl<S: AsyncRead + Unpin> AsyncRead for Watched<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let until = {
            let mut state = self.activity.state();
            state.reader = Some(cx.waker().clone());
            (state.requests == 0).then(|| state.idle_since + self.idle)
        };
        if let Some(until) = until {
            self.timer.as_mut().reset(until);
            if self.timer.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
            }
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Watched<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.inner).poll_write(cx, data);
        if matches!(written, Poll::Ready(Ok(n)) if n >= ANSWER) {
            self.activity.state().idle_since = Instant::now();
        }
        written
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// The body of an answer, with its request still in flight.
struct Answer {
    inner: Body,
    _request: InFlight,
}

impl HttpBody for Answer {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

async fn count(Extension(activity): Extension<Activity>, request: Request, next: Next) -> Response {
    let in_flight = activity.request();
    let (parts, body) = next.run(request).await.into_parts();
    let body = Body::new(Answer {
        inner: body,
        _request: in_flight,
    });
    Response::from_parts(parts, body)
}

/// Takes a connection only while there is room for it, keeps its place until it
/// is closed, and watches it.
#[derive(Clone)]
struct Limited<A> {
    inner: A,
    room: Arc<Semaphore>,
    idle: Duration,
}

type Service<S> = AddExtension<AddExtension<S, Activity>, Arc<OwnedSemaphorePermit>>;

impl<I, S, A> Accept<I, S> for Limited<A>
where
    A: Accept<I, S> + Clone + Send + 'static,
    A::Future: Send,
    I: Send + 'static,
    S: Send + 'static,
{
    type Stream = Watched<A::Stream>;
    type Service = Service<A::Service>;
    type Future = Pin<Box<dyn Future<Output = io::Result<(Self::Stream, Self::Service)>> + Send>>;

    fn accept(&self, stream: I, service: S) -> Self::Future {
        let place = self.room.clone().try_acquire_owned();
        let (inner, idle) = (self.inner.clone(), self.idle);
        Box::pin(async move {
            // Dropping the stream closes it.
            let place = place.map_err(|_| io::Error::other("too many connections"))?;
            let (stream, service) = inner.accept(stream, service).await?;
            let activity = Activity::new();
            let service = Extension(activity.clone()).layer(service);
            let stream = Watched {
                inner: stream,
                activity,
                idle,
                timer: Box::pin(tokio::time::sleep(idle)),
            };
            Ok((stream, Extension(Arc::new(place)).layer(service)))
        })
    }
}

/// Serves `app` on `listener` until `handle` says otherwise.
pub async fn serve(
    listener: TcpListener,
    tls: Option<RustlsConfig>,
    limits: Limits,
    handle: Handle,
    app: Router,
) -> io::Result<()> {
    listener.set_nonblocking(true)?;
    let room = Arc::new(Semaphore::new(limits.connections));
    let idle = limits.idle;
    let server = axum_server::from_tcp(listener).handle(handle);
    let app = app
        .layer(middleware::from_fn(count))
        .into_make_service_with_connect_info::<SocketAddr>();
    match tls {
        Some(config) => {
            let inner = RustlsAcceptor::new(config);
            let acceptor = Limited { inner, room, idle };
            server.acceptor(acceptor).serve(app).await
        }
        None => {
            let inner = DefaultAcceptor::new();
            let acceptor = Limited { inner, room, idle };
            server.acceptor(acceptor).serve(app).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    fn start(connections: usize, idle: Duration) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let slow = || async {
            tokio::time::sleep(Duration::from_millis(900)).await;
            "late"
        };
        let app = Router::new()
            .route("/", axum::routing::get(|| async { "ok" }))
            .route("/slow", axum::routing::get(slow));
        let limits = Limits { connections, idle };
        tokio::spawn(serve(listener, None, limits, Handle::new(), app));
        address
    }

    /// What arrives until the server closes, which it has to within a while.
    async fn rest(stream: &mut TcpStream) -> String {
        let mut got = Vec::new();
        let read = stream.read_to_end(&mut got);
        let _ = tokio::time::timeout(Duration::from_secs(5), read)
            .await
            .expect("the server keeps the connection");
        String::from_utf8_lossy(&got).into_owned()
    }

    #[tokio::test]
    async fn a_connection_has_to_send_the_head_of_a_request_in_time() {
        let address = start(10, Duration::from_millis(300));
        // Nothing, half a head, HTTP/2 without a request, and a connection
        // that is kept after its answer.
        for sent in [
            "",
            "GET / HTTP/1.1\r\nHost: a\r\n",
            "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0",
            "GET / HTTP/1.1\r\nHost: a\r\n\r\n",
        ] {
            let mut stream = TcpStream::connect(address).await.unwrap();
            stream.write_all(sent.as_bytes()).await.unwrap();
            let started = Instant::now();
            rest(&mut stream).await;
            assert!(started.elapsed() >= Duration::from_millis(200), "{sent:?}");
        }
    }

    #[tokio::test]
    async fn a_request_that_takes_longer_is_not_cut_off() {
        let address = start(10, Duration::from_millis(300));
        let mut stream = TcpStream::connect(address).await.unwrap();
        let request = b"GET /slow HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n";
        stream.write_all(request).await.unwrap();
        assert!(rest(&mut stream).await.ends_with("late"));
    }

    #[tokio::test]
    async fn there_are_no_more_connections_than_the_limit() {
        let address = start(1, Duration::from_secs(60));
        let request = b"GET / HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n";
        let held = TcpStream::connect(address).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut refused = TcpStream::connect(address).await.unwrap();
        let _ = refused.write_all(request).await;
        assert_eq!(rest(&mut refused).await, "");
        // The place is free again when the first is closed.
        drop(held);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut next = TcpStream::connect(address).await.unwrap();
        next.write_all(request).await.unwrap();
        assert!(rest(&mut next).await.starts_with("HTTP/1.1 200"));
    }
}
