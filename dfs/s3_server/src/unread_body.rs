//! Says `Connection: close` when a response is sent before the request's body
//! was read to its end, as for a refused PUT.
//!
//! The rest of the body is still on the connection, so the server closes it
//! after such a response. Without the header the client cannot know: it may
//! send its next request on the connection and lose it.

use axum::{
    body::{Body, Bytes},
    extract::Request,
    http::{header, HeaderValue},
    middleware::Next,
    response::Response,
};
use http_body::{Body as HttpBody, Frame, SizeHint};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

/// A request body that notes when it has been read to its end.
struct Watched {
    inner: Body,
    read: Arc<AtomicBool>,
}

impl HttpBody for Watched {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let frame = Pin::new(&mut self.inner).poll_frame(cx);
        if matches!(frame, Poll::Ready(None)) || self.inner.is_end_stream() {
            self.read.store(true, Ordering::Relaxed);
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

pub async fn layer(request: Request, next: Next) -> Response {
    let (parts, body) = request.into_parts();
    let read = Arc::new(AtomicBool::new(body.is_end_stream()));
    let body = Body::new(Watched {
        inner: body,
        read: read.clone(),
    });
    let mut response = next.run(Request::from_parts(parts, body)).await;
    if !read.load(Ordering::Relaxed) {
        response
            .headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{middleware, routing::put, Router};
    use tower::ServiceExt;

    #[tokio::test]
    async fn only_a_response_before_the_end_of_the_body_closes_the_connection() {
        let app = Router::new()
            .route("/refuse", put(|| async { "no" }))
            .route("/read", put(|body: Bytes| async move { body }))
            .layer(middleware::from_fn(layer));
        for (path, body, closes) in [
            ("/refuse", "data", true),
            ("/refuse", "", false),
            ("/read", "data", false),
            ("/read", "", false),
        ] {
            let request = Request::put(path).body(Body::from(body)).unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            let close = response.headers().get(header::CONNECTION);
            assert_eq!(
                close.is_some_and(|v| v == "close"),
                closes,
                "{path} {body:?}"
            );
        }
    }
}
