//! Request bodies as streams. The authentication middleware wraps a body in
//! the checks of its `x-amz-content-sha256` (`hashed`, `dechunked`); a
//! failed check is the stream's last item, a `BodyError` that the handler
//! turns into the S3 error. An upload is written as its body arrives and
//! published only after the stream ended without an error, so a body that
//! fails a check is never published. An aws-chunked body with trailers
//! becomes a body with HTTP trailers (`dechunked`), which `with_trailers`
//! hands to the handler once the data has ended.

use axum::body::{Body, Bytes};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::Response;
use dfs_common::auth::chunked::{ChunkedDecoder, ChunkedError};
use dfs_common::auth::AuthError;
use futures_util::stream::{self, BoxStream, Stream, StreamExt};
use http_body::Frame;
use http_body_util::BodyExt;
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};

/// A request body: its data, or why it is not the one the client signed or
/// could not be read.
pub type BodyStream = BoxStream<'static, Result<Bytes, BodyError>>;

#[derive(Debug)]
pub enum BodyError {
    /// The body fails a check of its signature or framing.
    Auth(AuthError),
    /// The body is larger than the request allows.
    TooLarge,
    /// The body could not be read (the connection failed or ended early).
    Read(String),
    /// The body is a copy of an object, which could not be read.
    Source(String),
}

impl std::fmt::Display for BodyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BodyError::Auth(e) => write!(f, "{}", e),
            BodyError::TooLarge => write!(f, "the request body is too large"),
            BodyError::Read(e) => write!(f, "the request body could not be read: {}", e),
            BodyError::Source(e) => write!(f, "the source could not be read: {}", e),
        }
    }
}

impl std::error::Error for BodyError {}

impl BodyError {
    /// The error a body stream wrapped in a `Body` failed with (a `Body`
    /// may wrap it in more than one `axum::Error`).
    fn from_axum(e: axum::Error) -> Self {
        let mut e = e.into_inner();
        loop {
            e = match e.downcast::<BodyError>() {
                Ok(e) => return *e,
                Err(e) => match e.downcast::<axum::Error>() {
                    Ok(inner) => inner.into_inner(),
                    Err(e) => return BodyError::Read(e.to_string()),
                },
            };
        }
    }

    /// The S3 answer to a request whose body failed.
    pub fn response(&self, resource: &str) -> Response {
        match self {
            BodyError::Auth(e) => {
                crate::iam_metrics::IAM_AUTH_REQUESTS
                    .with_label_values(&[
                        "failure",
                        &crate::auth_middleware::classify_auth_error(e),
                    ])
                    .inc();
                crate::auth_middleware::s3_error_response(e)
            }
            BodyError::TooLarge => entity_too_large(resource),
            BodyError::Source(e) => {
                tracing::error!("{}: reading the source of a copy failed: {}", resource, e);
                crate::objects::error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalError",
                    "The source of the copy could not be read.",
                    resource,
                )
            }
            BodyError::Read(e) => {
                tracing::warn!("{}: reading the request body failed: {}", resource, e);
                crate::objects::error(
                    StatusCode::BAD_REQUEST,
                    "IncompleteBody",
                    "The request body could not be read.",
                    resource,
                )
            }
        }
    }
}

pub fn entity_too_large(resource: &str) -> Response {
    crate::objects::error(
        StatusCode::BAD_REQUEST,
        "EntityTooLarge",
        "Your proposed upload exceeds the maximum allowed object size.",
        resource,
    )
}

/// The data of a request body.
pub fn stream(body: Body) -> BodyStream {
    with_trailers(body).0
}

/// The trailers of a body, set when its data has ended.
#[derive(Clone, Default)]
pub struct Trailers(Arc<Mutex<Option<HeaderMap>>>);

impl Trailers {
    /// The trailers the body ended with, once it has ended.
    pub fn get(&self) -> Option<HeaderMap> {
        self.0.lock().ok().and_then(|t| t.clone())
    }
}

/// The data of a request body, and its trailers once the data has ended.
pub fn with_trailers(body: Body) -> (BodyStream, Trailers) {
    let trailers = Trailers::default();
    let slot = trailers.clone();
    let data = stream::unfold(Some(body), move |body| {
        let slot = slot.clone();
        async move {
            let mut body = body?;
            loop {
                match body.frame().await {
                    None => return None,
                    Some(Err(e)) => return Some((Err(BodyError::from_axum(e)), None)),
                    Some(Ok(frame)) => match frame.into_data() {
                        Ok(data) => return Some((Ok(data), Some(body))),
                        Err(frame) => {
                            if let (Ok(t), Ok(mut slot)) = (frame.into_trailers(), slot.0.lock()) {
                                *slot = Some(t);
                            }
                        }
                    },
                }
            }
        }
    });
    (data.boxed(), trailers)
}

/// A whole body of at most `limit` bytes, read to its end so that its
/// checks are made.
pub async fn read_all(body: Body, limit: usize) -> Result<Bytes, BodyError> {
    let mut body = stream(body);
    let mut data = Vec::new();
    while let Some(piece) = body.next().await {
        let piece = piece?;
        if data.len() + piece.len() > limit {
            return Err(BodyError::TooLarge);
        }
        data.extend_from_slice(&piece);
    }
    Ok(data.into())
}

/// `inner`, failing at its end unless its SHA-256 is `declared` (hex).
pub fn hashed<S>(inner: S, declared: String) -> impl Stream<Item = Result<Bytes, BodyError>>
where
    S: Stream<Item = Result<Bytes, BodyError>> + Unpin,
{
    stream::unfold(Some((inner, Sha256::new(), declared)), |state| async move {
        let (mut inner, mut hasher, declared) = state?;
        match inner.next().await {
            Some(Ok(piece)) => {
                hasher.update(&piece);
                Some((Ok(piece), Some((inner, hasher, declared))))
            }
            Some(Err(e)) => Some((Err(e), None)),
            None if hex::encode(hasher.finalize()).eq_ignore_ascii_case(&declared) => None,
            None => Some((Err(BodyError::Auth(AuthError::PayloadHashMismatch)), None)),
        }
    })
}

fn chunked_error(e: ChunkedError) -> BodyError {
    BodyError::Auth(match e {
        ChunkedError::Malformed => AuthError::MalformedChunkedBody,
        ChunkedError::BadSignature => AuthError::ChunkSignatureDoesNotMatch,
        ChunkedError::MalformedTrailer => AuthError::MalformedTrailer,
    })
}

/// The trailers a decoder read, as HTTP trailers.
fn trailer_map(decoder: &ChunkedDecoder) -> Result<HeaderMap, BodyError> {
    let mut map = HeaderMap::new();
    for (name, value) in decoder.trailers() {
        let name = HeaderName::from_bytes(name.as_bytes());
        let value = HeaderValue::from_str(value);
        let (Ok(name), Ok(value)) = (name, value) else {
            return Err(chunked_error(ChunkedError::MalformedTrailer));
        };
        map.append(name, value);
    }
    Ok(map)
}

/// The aws-chunked body `inner` as frames: its data, decoded (and its chunk
/// signatures checked) by `decoder` as it arrives, then the trailers the
/// decoder read, if it reads them. It fails as soon as a chunk is wrong or
/// the data exceeds `decoded_length`, and at its end unless the body ended
/// with its final chunk (and trailers) and had `decoded_length` bytes of
/// data.
pub fn dechunked<S>(
    inner: S,
    decoder: ChunkedDecoder,
    decoded_length: Option<u64>,
) -> impl Stream<Item = Result<Frame<Bytes>, BodyError>>
where
    S: Stream<Item = Result<Bytes, BodyError>> + Unpin,
{
    stream::unfold(Some((inner, decoder, 0u64)), move |state| async move {
        let (mut inner, mut decoder, mut length) = state?;
        loop {
            let fail = |e| Some((Err(e), None));
            match inner.next().await {
                Some(Ok(piece)) => {
                    let mut data = Vec::new();
                    if let Err(e) = decoder.push(&piece, &mut data) {
                        return fail(chunked_error(e));
                    }
                    length += data.len() as u64;
                    if decoded_length.is_some_and(|n| length > n) {
                        return fail(chunked_error(ChunkedError::Malformed));
                    }
                    if !data.is_empty() {
                        let frame = Frame::data(Bytes::from(data));
                        return Some((Ok(frame), Some((inner, decoder, length))));
                    }
                }
                Some(Err(e)) => return fail(e),
                None => {
                    return match decoder.finish() {
                        Err(e) => fail(chunked_error(e)),
                        Ok(()) if decoded_length.is_some_and(|n| n != length) => {
                            fail(chunked_error(ChunkedError::Malformed))
                        }
                        Ok(()) if decoder.trailers().is_empty() => None,
                        Ok(()) => match trailer_map(&decoder) {
                            Ok(map) => Some((Ok(Frame::trailers(map)), None)),
                            Err(e) => fail(e),
                        },
                    }
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pieces(parts: &[&'static [u8]]) -> BodyStream {
        let parts: Vec<_> = parts.iter().map(|p| Ok(Bytes::from_static(p))).collect();
        stream::iter(parts).boxed()
    }

    /// The data frames of a dechunked body.
    fn dechunked_data(
        inner: BodyStream,
        decoder: ChunkedDecoder,
        decoded_length: Option<u64>,
    ) -> impl Stream<Item = Result<Bytes, BodyError>> {
        dechunked(inner, decoder, decoded_length).filter_map(|f| async move {
            match f {
                Ok(frame) => frame.into_data().ok().map(Ok),
                Err(e) => Some(Err(e)),
            }
        })
    }

    #[tokio::test]
    async fn test_trailers_reach_the_handler_after_the_data() {
        let framed: &'static [u8] = b"5\r\nhello\r\n0\r\nx-amz-checksum-crc32:NhCmhg==\r\n\r\n";
        let body = Body::new(http_body_util::StreamBody::new(dechunked(
            pieces(&[&framed[..9], &framed[9..]]),
            ChunkedDecoder::with_trailers(None),
            Some(5),
        )));
        let (data, trailers) = with_trailers(body);
        assert!(trailers.get().is_none());
        let (data, err) = drain(data).await;
        assert_eq!(data, b"hello");
        assert!(err.is_none());
        assert_eq!(
            trailers.get().unwrap()["x-amz-checksum-crc32"],
            "NhCmhg==",
            "the trailers are there once the data has ended"
        );

        let body = Body::new(http_body_util::StreamBody::new(dechunked(
            pieces(&[b"5\r\nhello\r\n0\r\nbad trailer\r\n\r\n"]),
            ChunkedDecoder::with_trailers(None),
            None,
        )));
        let (_, err) = drain(stream(body)).await;
        assert!(matches!(
            err,
            Some(BodyError::Auth(AuthError::MalformedTrailer))
        ));
    }

    /// The data a stream yields, and the error it ended with.
    async fn drain(
        s: impl Stream<Item = Result<Bytes, BodyError>>,
    ) -> (Vec<u8>, Option<BodyError>) {
        let mut s = Box::pin(s);
        let mut data = Vec::new();
        while let Some(piece) = s.next().await {
            match piece {
                Ok(p) => data.extend_from_slice(&p),
                Err(e) => {
                    assert!(s.next().await.is_none(), "nothing follows an error");
                    return (data, Some(e));
                }
            }
        }
        (data, None)
    }

    #[tokio::test]
    async fn test_hashed_fails_at_the_end_unless_the_hash_matches() {
        let sha = hex::encode(Sha256::digest(b"hello world"));
        let (data, err) = drain(hashed(pieces(&[b"hello", b" ", b"world"]), sha.clone())).await;
        assert_eq!(data, b"hello world");
        assert!(err.is_none());
        let (_, err) = drain(hashed(pieces(&[b"hello", b" world"]), sha.to_uppercase())).await;
        assert!(err.is_none(), "hex in either case");

        let (data, err) = drain(hashed(pieces(&[b"hello", b" there"]), sha.clone())).await;
        assert_eq!(data, b"hello there", "the data passes before the check");
        assert!(matches!(
            err,
            Some(BodyError::Auth(AuthError::PayloadHashMismatch))
        ));
        let (_, err) = drain(hashed(pieces(&[b"hello"]), sha.clone())).await;
        assert!(
            matches!(err, Some(BodyError::Auth(AuthError::PayloadHashMismatch))),
            "a body that ends early"
        );

        let failing = stream::iter([
            Ok(Bytes::from_static(b"hello")),
            Err(BodyError::Read("reset".into())),
        ]);
        let (_, err) = drain(hashed(failing, sha)).await;
        assert!(matches!(err, Some(BodyError::Read(_))));
    }

    #[tokio::test]
    async fn test_dechunked_checks_framing_and_length() {
        let framed: &'static [u8] = b"4;chunk-signature=aa\r\ndata\r\n0;chunk-signature=bb\r\n\r\n";
        let split = || pieces(&[&framed[..3], &framed[3..25], &framed[25..]]);
        let (data, err) = drain(dechunked_data(split(), ChunkedDecoder::new(None), Some(4))).await;
        assert_eq!(data, b"data");
        assert!(err.is_none());
        let (_, err) = drain(dechunked_data(split(), ChunkedDecoder::new(None), None)).await;
        assert!(err.is_none());

        for wrong in [3, 5] {
            let (_, err) = drain(dechunked_data(
                split(),
                ChunkedDecoder::new(None),
                Some(wrong),
            ))
            .await;
            assert!(
                matches!(err, Some(BodyError::Auth(AuthError::MalformedChunkedBody))),
                "x-amz-decoded-content-length {wrong}"
            );
        }
        let (_, err) = drain(dechunked_data(
            pieces(&[&framed[..30]]),
            ChunkedDecoder::new(None),
            None,
        ))
        .await;
        assert!(matches!(
            err,
            Some(BodyError::Auth(AuthError::MalformedChunkedBody))
        ));

        let verifier = dfs_common::auth::chunked::ChunkVerifier::new(
            vec![1; 32],
            "t".into(),
            "s".into(),
            "seed".into(),
        );
        let (data, err) = drain(dechunked_data(
            split(),
            ChunkedDecoder::new(Some(verifier)),
            Some(4),
        ))
        .await;
        assert_eq!(
            data, b"dat",
            "the pieces before the one that ends a chunk pass before its check"
        );
        assert!(matches!(
            err,
            Some(BodyError::Auth(AuthError::ChunkSignatureDoesNotMatch))
        ));
    }

    #[tokio::test]
    async fn test_errors_survive_a_body() {
        let body = Body::from_stream(hashed(pieces(&[b"x"]), "00".repeat(32)));
        let (data, err) = drain(stream(body)).await;
        assert_eq!(data, b"x");
        assert!(
            matches!(err, Some(BodyError::Auth(AuthError::PayloadHashMismatch))),
            "the handler sees the middleware's error"
        );
        let body = Body::from_stream(hashed(pieces(&[b"x"]), "00".repeat(32)));
        assert!(matches!(
            read_all(body, 10).await,
            Err(BodyError::Auth(AuthError::PayloadHashMismatch))
        ));
        assert!(matches!(
            read_all(Body::from("0123456789x"), 10).await,
            Err(BodyError::TooLarge)
        ));
        assert_eq!(
            read_all(Body::from("0123456789"), 10).await.unwrap(),
            "0123456789"
        );
    }
}
