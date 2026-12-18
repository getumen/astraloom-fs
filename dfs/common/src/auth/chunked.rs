//! aws-chunked request bodies (`x-amz-content-sha256:
//! STREAMING-AWS4-HMAC-SHA256-PAYLOAD`). Each chunk is
//! `<hex size>;chunk-signature=<signature>\r\n<data>\r\n`; the body ends
//! with a chunk of size 0. Each signature signs its chunk and the previous
//! signature, starting from the request's.

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
type HmacSha256 = Hmac<Sha256>;

/// SHA-256 of the empty string, part of every chunk's string to sign.
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// The longest chunk header accepted (`<hex size>;chunk-signature=<64 hex>`
/// is under 90 bytes).
const MAX_HEADER_BYTES: usize = 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkedError {
    /// The body is not a well-formed aws-chunked body.
    Malformed,
    /// A chunk's signature is missing or wrong.
    BadSignature,
}

/// Decodes an aws-chunked body as it arrives, in pieces split anywhere,
/// holding no more than one chunk header. With a verifier, every chunk's
/// signature, the final empty chunk's included, must be right. A chunk's
/// signature is checked once its data and CRLF have arrived, so its data is
/// passed on before it is verified: it is the body's data only if `finish`
/// succeeds, and a consumer must not commit it before then.
pub struct ChunkedDecoder {
    verifier: Option<ChunkVerifier>,
    state: State,
}

enum State {
    /// Reading a chunk header up to its CRLF.
    Header(Vec<u8>),
    /// Reading the `remaining` bytes of a chunk's data.
    Data { remaining: usize, chunk: Chunk },
    /// Reading the CRLF after a chunk's data (`seen` bytes of it so far).
    Crlf { seen: usize, chunk: Chunk },
    /// After the final chunk: nothing more may follow.
    Done,
    /// After an error: it is the answer from then on.
    Failed(ChunkedError),
}

struct Chunk {
    /// Whether this is the final, empty chunk.
    last: bool,
    /// The header's extension (`chunk-signature=...`).
    extension: String,
    hasher: Sha256,
}

impl ChunkedDecoder {
    pub fn new(verifier: Option<ChunkVerifier>) -> Self {
        Self {
            verifier,
            state: State::Header(Vec::new()),
        }
    }

    /// Decodes the next piece of the body, appending its data to `out`.
    pub fn push(&mut self, input: &[u8], out: &mut Vec<u8>) -> Result<(), ChunkedError> {
        let mut input = input;
        while !input.is_empty() {
            let state = std::mem::replace(&mut self.state, State::Done);
            self.state = match self.step(state, &mut input, out) {
                Ok(state) => state,
                Err(e) => State::Failed(e),
            };
            if let State::Failed(e) = &self.state {
                return Err(e.clone());
            }
        }
        Ok(())
    }

    /// Succeeds only if the body ended right after its final chunk.
    pub fn finish(&self) -> Result<(), ChunkedError> {
        match &self.state {
            State::Done => Ok(()),
            State::Failed(e) => Err(e.clone()),
            _ => Err(ChunkedError::Malformed),
        }
    }

    /// Consumes the start of `input` in `state`; the next state.
    fn step(
        &mut self,
        state: State,
        input: &mut &[u8],
        out: &mut Vec<u8>,
    ) -> Result<State, ChunkedError> {
        match state {
            State::Failed(e) => Err(e),
            State::Done => Err(ChunkedError::Malformed),
            State::Header(mut line) => {
                // The CRLF may be split between pieces.
                let from = line.len().saturating_sub(1);
                let n = input.len().min(MAX_HEADER_BYTES + 2 - line.len());
                line.extend_from_slice(&input[..n]);
                let Some(end) = line[from..].windows(2).position(|w| w == b"\r\n") else {
                    if line.len() >= MAX_HEADER_BYTES + 2 {
                        return Err(ChunkedError::Malformed);
                    }
                    *input = &input[n..];
                    return Ok(State::Header(line));
                };
                let end = from + end;
                // What followed the CRLF is the chunk's data.
                *input = &input[n - (line.len() - end - 2)..];
                let header =
                    std::str::from_utf8(&line[..end]).map_err(|_| ChunkedError::Malformed)?;
                let (size, extension) = header.split_once(';').unwrap_or((header, ""));
                let size = usize::from_str_radix(size, 16).map_err(|_| ChunkedError::Malformed)?;
                let chunk = Chunk {
                    last: size == 0,
                    extension: extension.to_string(),
                    hasher: Sha256::new(),
                };
                Ok(State::Data {
                    remaining: size,
                    chunk,
                })
            }
            State::Data {
                remaining,
                mut chunk,
            } => {
                let n = input.len().min(remaining);
                chunk.hasher.update(&input[..n]);
                out.extend_from_slice(&input[..n]);
                *input = &input[n..];
                Ok(if remaining == n {
                    State::Crlf { seen: 0, chunk }
                } else {
                    State::Data {
                        remaining: remaining - n,
                        chunk,
                    }
                })
            }
            State::Crlf { seen, chunk } => {
                if input[0] != b"\r\n"[seen] {
                    return Err(ChunkedError::Malformed);
                }
                *input = &input[1..];
                if seen == 0 {
                    return Ok(State::Crlf { seen: 1, chunk });
                }
                self.verify(chunk)
            }
        }
    }

    /// Checks the signature of a chunk that has fully arrived; the next state.
    fn verify(&mut self, chunk: Chunk) -> Result<State, ChunkedError> {
        if let Some(v) = self.verifier.as_mut() {
            let signature = chunk
                .extension
                .strip_prefix("chunk-signature=")
                .ok_or(ChunkedError::BadSignature)?;
            if !v.verify_chunk_hash(&hex::encode(chunk.hasher.finalize()), signature) {
                return Err(ChunkedError::BadSignature);
            }
        }
        Ok(if chunk.last {
            State::Done
        } else {
            State::Header(Vec::new())
        })
    }
}

pub struct ChunkVerifier {
    signing_key: Vec<u8>,
    timestamp: String,
    scope: String,
    prev_signature: String,
}

impl ChunkVerifier {
    pub fn new(
        signing_key: Vec<u8>,
        timestamp: String,
        scope: String,
        seed_signature: String,
    ) -> Self {
        Self {
            signing_key,
            timestamp,
            scope,
            prev_signature: seed_signature,
        }
    }

    /// Whether `expected_signature` signs the chunk whose SHA-256 is
    /// `chunk_hash` (hex) after the previous chunk.
    pub fn verify_chunk_hash(&mut self, chunk_hash: &str, expected_signature: &str) -> bool {
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{}\n{}\n{}\n{}\n{}",
            self.timestamp, self.scope, self.prev_signature, EMPTY_SHA256, chunk_hash
        );

        let mut mac = HmacSha256::new_from_slice(&self.signing_key).unwrap();
        mac.update(string_to_sign.as_bytes());
        let signature = hex::encode(mac.finalize().into_bytes());

        use subtle::ConstantTimeEq;
        let sig_bytes = signature.as_bytes();
        let expected_bytes = expected_signature.as_bytes();

        if sig_bytes.len() == expected_bytes.len() && sig_bytes.ct_eq(expected_bytes).into() {
            self.prev_signature = signature;
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ChunkVerifier, ChunkedDecoder, ChunkedError};
    use hmac::{Hmac, Mac};
    use sha2::{Digest, Sha256};

    type HmacSha256 = Hmac<Sha256>;

    const TIMESTAMP: &str = "20240101T000000Z";
    const SCOPE: &str = "20240101/us-east-1/s3/aws4_request";

    fn test_signing_key() -> Vec<u8> {
        b"test-signing-key".to_vec()
    }

    fn sha256_hex(data: &[u8]) -> String {
        hex::encode(Sha256::digest(data))
    }

    fn compute_expected_signature(
        signing_key: &[u8],
        timestamp: &str,
        scope: &str,
        prev_signature: &str,
        chunk_data: &[u8],
    ) -> String {
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{}\n{}\n{}\n{}\n{}",
            timestamp,
            scope,
            prev_signature,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            sha256_hex(chunk_data)
        );

        let mut mac = HmacSha256::new_from_slice(signing_key).unwrap();
        mac.update(string_to_sign.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    #[test]
    fn verify_chained_chunk_signatures() {
        let signing_key = test_signing_key();
        let mut verifier = ChunkVerifier::new(
            signing_key.clone(),
            TIMESTAMP.into(),
            SCOPE.into(),
            "seed-signature".into(),
        );

        let chunk1 = b"chunk-1-data";
        let sig1 =
            compute_expected_signature(&signing_key, TIMESTAMP, SCOPE, "seed-signature", chunk1);
        assert!(verifier.verify_chunk_hash(&sha256_hex(chunk1), &sig1));

        let chunk2 = b"chunk-2-data";
        let sig2 = compute_expected_signature(&signing_key, TIMESTAMP, SCOPE, &sig1, chunk2);
        assert!(
            !verifier.verify_chunk_hash(&sha256_hex(chunk2), &sig1),
            "a signature that does not chain from the previous one"
        );
        assert!(verifier.verify_chunk_hash(&sha256_hex(chunk2), &sig2));
    }

    fn chunked_body(signing_key: &[u8], seed: &str, chunks: &[&[u8]]) -> Vec<u8> {
        let mut body = Vec::new();
        let mut prev = seed.to_string();
        for chunk in chunks.iter().copied().chain([&b""[..]]) {
            let sig = compute_expected_signature(signing_key, TIMESTAMP, SCOPE, &prev, chunk);
            body.extend_from_slice(
                format!("{:x};chunk-signature={}\r\n", chunk.len(), sig).as_bytes(),
            );
            body.extend_from_slice(chunk);
            body.extend_from_slice(b"\r\n");
            prev = sig;
        }
        body
    }

    fn verifier() -> Option<ChunkVerifier> {
        Some(ChunkVerifier::new(
            test_signing_key(),
            TIMESTAMP.into(),
            SCOPE.into(),
            "seed".into(),
        ))
    }

    /// The whole-body decoder the gateway used before it streamed bodies:
    /// the reference the incremental decoder must agree with.
    fn decode_whole(
        body: &[u8],
        mut verifier: Option<ChunkVerifier>,
    ) -> Result<Vec<u8>, ChunkedError> {
        let mut data = Vec::with_capacity(body.len());
        let mut rest = body;
        loop {
            let end = rest
                .windows(2)
                .position(|w| w == b"\r\n")
                .ok_or(ChunkedError::Malformed)?;
            let header = std::str::from_utf8(&rest[..end]).map_err(|_| ChunkedError::Malformed)?;
            rest = &rest[end + 2..];
            let (size, extension) = header.split_once(';').unwrap_or((header, ""));
            let size = usize::from_str_radix(size, 16).map_err(|_| ChunkedError::Malformed)?;
            let end = size.checked_add(2).ok_or(ChunkedError::Malformed)?;
            if rest.len() < end || &rest[size..end] != b"\r\n" {
                return Err(ChunkedError::Malformed);
            }
            let chunk = &rest[..size];
            if let Some(v) = verifier.as_mut() {
                let signature = extension
                    .strip_prefix("chunk-signature=")
                    .ok_or(ChunkedError::BadSignature)?;
                if !v.verify_chunk_hash(&sha256_hex(chunk), signature) {
                    return Err(ChunkedError::BadSignature);
                }
            }
            data.extend_from_slice(chunk);
            rest = &rest[end..];
            if size == 0 {
                return if rest.is_empty() {
                    Ok(data)
                } else {
                    Err(ChunkedError::Malformed)
                };
            }
        }
    }

    /// Decodes `body` pushed in pieces ending at `cuts`.
    fn decode_in_pieces(
        body: &[u8],
        verifier: Option<ChunkVerifier>,
        cuts: &[usize],
    ) -> Result<Vec<u8>, ChunkedError> {
        let mut decoder = ChunkedDecoder::new(verifier);
        let mut out = Vec::new();
        let mut from = 0;
        for &to in cuts.iter().chain([&body.len()]) {
            decoder.push(&body[from..to], &mut out)?;
            from = to;
        }
        decoder.finish().map(|()| out)
    }

    /// Small deterministic pseudo-random numbers.
    struct Lcg(u64);
    impl Lcg {
        fn below(&mut self, n: usize) -> usize {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((self.0 >> 33) as usize) % n.max(1)
        }
    }

    /// Cut points: every byte, none, and random ones.
    fn splits(len: usize, rng: &mut Lcg) -> Vec<Vec<usize>> {
        let mut out = vec![vec![], (1..len).collect()];
        for _ in 0..8 {
            let mut cuts: Vec<usize> = (0..rng.below(6)).map(|_| rng.below(len + 1)).collect();
            cuts.sort();
            out.push(cuts);
        }
        out
    }

    fn assert_agrees(body: &[u8], rng: &mut Lcg, what: &str) {
        for signed in [true, false] {
            let v = || if signed { verifier() } else { None };
            let expected = decode_whole(body, v());
            for cuts in splits(body.len(), rng) {
                assert_eq!(
                    decode_in_pieces(body, v(), &cuts),
                    expected,
                    "{what} (signed: {signed}) cut at {cuts:?}"
                );
            }
        }
    }

    #[test]
    fn decoding_in_pieces_agrees_with_the_whole_body_decoder() {
        let key = test_signing_key();
        let mut rng = Lcg(7);
        let bodies = [
            chunked_body(&key, "seed", &[b"hello ", b"world"]),
            chunked_body(&key, "seed", &[]),
            chunked_body(&key, "seed", &[&[b'\r'; 17], b"\n", &[0xff; 300]]),
            chunked_body(&key, "another", &[b"hello"]),
        ];
        for body in &bodies {
            assert_agrees(body, &mut rng, "a whole body");
            for at in 0..body.len() {
                assert_agrees(&body[..at], &mut rng, &format!("truncated at {at}"));
                let mut changed = body.clone();
                changed[at] ^= 0x01;
                assert_agrees(&changed, &mut rng, &format!("byte {at} changed"));
            }
            let mut longer = body.clone();
            longer.extend_from_slice(b"x");
            assert_agrees(&longer, &mut rng, "a byte after the final chunk");
        }
    }

    #[test]
    fn decode_verifies_every_chunk() {
        let body = chunked_body(&test_signing_key(), "seed", &[b"hello ", b"world"]);
        let every_byte: Vec<usize> = (1..body.len()).collect();
        assert_eq!(
            decode_in_pieces(&body, verifier(), &every_byte).unwrap(),
            b"hello world"
        );
        assert_eq!(decode_in_pieces(&body, None, &[]).unwrap(), b"hello world");

        let mut tampered = body.clone();
        let at = tampered.windows(5).position(|w| w == b"world").unwrap();
        tampered[at] = b'W';
        assert_eq!(
            decode_in_pieces(&tampered, verifier(), &[at + 2]),
            Err(ChunkedError::BadSignature)
        );

        let other_seed = chunked_body(&test_signing_key(), "another", &[b"hello ", b"world"]);
        assert_eq!(
            decode_in_pieces(&other_seed, verifier(), &[]),
            Err(ChunkedError::BadSignature)
        );

        let end = body.len() - b"0;chunk-signature=".len() - 64 - 4;
        assert_eq!(
            decode_in_pieces(&body[..end], None, &[]),
            Err(ChunkedError::Malformed),
            "a body without its final chunk is incomplete"
        );
        assert_eq!(
            decode_in_pieces(b"5\r\nab\r\n0\r\n\r\n", None, &[]),
            Err(ChunkedError::Malformed),
            "a chunk shorter than its size"
        );
        assert_eq!(
            decode_in_pieces(&[b'1'; 2000], None, &[1000]),
            Err(ChunkedError::Malformed),
            "a header without an end is not held"
        );
    }

    #[test]
    fn a_failed_decoder_stays_failed() {
        let mut decoder = ChunkedDecoder::new(None);
        let mut out = Vec::new();
        assert!(decoder.push(b"zz\r\n", &mut out).is_err());
        assert_eq!(
            decoder.push(b"0\r\n\r\n", &mut out),
            Err(ChunkedError::Malformed)
        );
        assert_eq!(decoder.finish(), Err(ChunkedError::Malformed));
    }
}
