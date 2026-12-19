//! aws-chunked request bodies (`x-amz-content-sha256:
//! STREAMING-AWS4-HMAC-SHA256-PAYLOAD`). Each chunk is
//! `<hex size>;chunk-signature=<signature>\r\n<data>\r\n`; the body ends
//! with a chunk of size 0. Each signature signs its chunk and the previous
//! signature, starting from the request's.
//!
//! With trailers (`STREAMING-UNSIGNED-PAYLOAD-TRAILER`, whose chunks are
//! `<hex size>\r\n<data>\r\n`, or `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER`),
//! the final chunk's header line is followed by trailer lines
//! `<name>:<value>\r\n` and an empty line. A signed body's trailers end with
//! `x-amz-trailer-signature:<signature>`, which signs the other trailers
//! (each `<name>:<value>\n`) after the final chunk's signature.

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
type HmacSha256 = Hmac<Sha256>;

/// SHA-256 of the empty string, part of every chunk's string to sign.
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// The longest chunk header accepted (`<hex size>;chunk-signature=<64 hex>`
/// is under 90 bytes).
const MAX_HEADER_BYTES: usize = 1024;
/// The longest trailer section accepted.
const MAX_TRAILER_BYTES: usize = 4096;
/// The trailer that signs the others.
const TRAILER_SIGNATURE: &str = "x-amz-trailer-signature";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkedError {
    /// The body is not a well-formed aws-chunked body.
    Malformed,
    /// A chunk's or the trailers' signature is missing or wrong.
    BadSignature,
    /// The trailers are not well-formed.
    MalformedTrailer,
}

/// Decodes an aws-chunked body as it arrives, in pieces split anywhere,
/// holding no more than one chunk header. With a verifier, every chunk's
/// signature, the final empty chunk's included, must be right. A chunk's
/// signature is checked once its data and CRLF have arrived, so its data is
/// passed on before it is verified: it is the body's data only if `finish`
/// succeeds, and a consumer must not commit it before then. A decoder made
/// `with_trailers` reads (and with a verifier checks) the trailers after the
/// final chunk.
pub struct ChunkedDecoder {
    verifier: Option<ChunkVerifier>,
    expect_trailers: bool,
    trailers: Vec<(String, String)>,
    state: State,
}

enum State {
    /// Reading a chunk header up to its CRLF.
    Header(Vec<u8>),
    /// Reading the `remaining` bytes of a chunk's data.
    Data { remaining: usize, chunk: Chunk },
    /// Reading the CRLF after a chunk's data (`seen` bytes of it so far).
    Crlf { seen: usize, chunk: Chunk },
    /// Reading the trailers after the final chunk, up to the empty line.
    Trailers(Vec<u8>),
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
            expect_trailers: false,
            trailers: Vec::new(),
            state: State::Header(Vec::new()),
        }
    }

    /// A decoder of a body whose final chunk is followed by trailers.
    pub fn with_trailers(verifier: Option<ChunkVerifier>) -> Self {
        Self {
            expect_trailers: true,
            ..Self::new(verifier)
        }
    }

    /// The trailers (names in lower case, without the trailer signature),
    /// once `finish` succeeded.
    pub fn trailers(&self) -> &[(String, String)] {
        &self.trailers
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
                if chunk.last && self.expect_trailers {
                    // The trailers follow the final chunk's header line.
                    self.verify_signature(chunk)?;
                    return Ok(State::Trailers(Vec::new()));
                }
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
                let last = chunk.last;
                self.verify_signature(chunk)?;
                Ok(if last {
                    State::Done
                } else {
                    State::Header(Vec::new())
                })
            }
            State::Trailers(mut section) => {
                // Up to the empty line: right away, or after the last trailer.
                while let Some((&b, rest)) = input.split_first() {
                    *input = rest;
                    section.push(b);
                    if section == b"\r\n" || section.ends_with(b"\r\n\r\n") {
                        self.read_trailers(&section)?;
                        return Ok(State::Done);
                    }
                    if section.len() > MAX_TRAILER_BYTES {
                        return Err(ChunkedError::MalformedTrailer);
                    }
                }
                Ok(State::Trailers(section))
            }
        }
    }

    /// Parses the trailer section (ending with its empty line) and checks
    /// its signature.
    fn read_trailers(&mut self, section: &[u8]) -> Result<(), ChunkedError> {
        let text = std::str::from_utf8(section).map_err(|_| ChunkedError::MalformedTrailer)?;
        let mut signature = None;
        let mut canonical = String::new();
        for line in text.split("\r\n").filter(|l| !l.is_empty()) {
            let (name, value) = line.split_once(':').ok_or(ChunkedError::MalformedTrailer)?;
            let (name, value) = (name.trim().to_ascii_lowercase(), value.trim());
            if name.is_empty() {
                return Err(ChunkedError::MalformedTrailer);
            }
            if name == TRAILER_SIGNATURE {
                signature = Some(value.to_string());
                continue;
            }
            canonical.push_str(&format!("{}:{}\n", name, value));
            self.trailers.push((name, value.to_string()));
        }
        if let Some(v) = self.verifier.as_mut() {
            let signature = signature.ok_or(ChunkedError::BadSignature)?;
            if !v.verify_trailer(canonical.as_bytes(), &signature) {
                return Err(ChunkedError::BadSignature);
            }
        }
        Ok(())
    }

    /// Checks the signature of a chunk that has fully arrived.
    fn verify_signature(&mut self, chunk: Chunk) -> Result<(), ChunkedError> {
        if let Some(v) = self.verifier.as_mut() {
            let signature = chunk
                .extension
                .strip_prefix("chunk-signature=")
                .ok_or(ChunkedError::BadSignature)?;
            if !v.verify_chunk_hash(&hex::encode(chunk.hasher.finalize()), signature) {
                return Err(ChunkedError::BadSignature);
            }
        }
        Ok(())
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
        self.verify(&string_to_sign, expected_signature)
    }

    /// Whether `expected_signature` signs the canonical trailers
    /// (`<name>:<value>\n` each) after the final chunk.
    pub fn verify_trailer(&mut self, canonical: &[u8], expected_signature: &str) -> bool {
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256-TRAILER\n{}\n{}\n{}\n{}",
            self.timestamp,
            self.scope,
            self.prev_signature,
            hex::encode(Sha256::digest(canonical))
        );
        self.verify(&string_to_sign, expected_signature)
    }

    fn verify(&mut self, string_to_sign: &str, expected_signature: &str) -> bool {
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

    fn trailer_signature(key: &[u8], prev: &str, canonical: &str) -> String {
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256-TRAILER\n{}\n{}\n{}\n{}",
            TIMESTAMP,
            SCOPE,
            prev,
            sha256_hex(canonical.as_bytes())
        );
        let mut mac = HmacSha256::new_from_slice(key).unwrap();
        mac.update(string_to_sign.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    /// A STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER body: signed chunks,
    /// the final chunk's header line, the trailers and their signature.
    fn signed_trailer_body(key: &[u8], chunks: &[&[u8]], trailer: &str) -> Vec<u8> {
        let mut body = Vec::new();
        let mut prev = "seed".to_string();
        for chunk in chunks.iter().copied().chain([&b""[..]]) {
            let sig = compute_expected_signature(key, TIMESTAMP, SCOPE, &prev, chunk);
            body.extend_from_slice(
                format!("{:x};chunk-signature={}\r\n", chunk.len(), sig).as_bytes(),
            );
            if !chunk.is_empty() {
                body.extend_from_slice(chunk);
                body.extend_from_slice(b"\r\n");
            }
            prev = sig;
        }
        let sig = trailer_signature(key, &prev, &format!("{}\n", trailer));
        body.extend_from_slice(
            format!("{}\r\nx-amz-trailer-signature:{}\r\n\r\n", trailer, sig).as_bytes(),
        );
        body
    }

    /// The data and trailers of a body.
    type Decoded = (Vec<u8>, Vec<(String, String)>);

    fn decode_trailers(
        body: &[u8],
        verifier: Option<ChunkVerifier>,
        cuts: &[usize],
    ) -> Result<Decoded, ChunkedError> {
        let mut decoder = ChunkedDecoder::with_trailers(verifier);
        let mut out = Vec::new();
        let mut from = 0;
        for &to in cuts.iter().chain([&body.len()]) {
            decoder.push(&body[from..to], &mut out)?;
            from = to;
        }
        decoder.finish()?;
        Ok((out, decoder.trailers().to_vec()))
    }

    #[test]
    fn unsigned_trailers_follow_the_final_chunk() {
        // As botocore's AwsChunkedWrapper frames it.
        let body = b"5\r\nhello\r\n6\r\n world\r\n0\r\nx-amz-checksum-crc32:DUoRhQ==\r\n\r\n";
        let expected = (
            b"hello world".to_vec(),
            vec![("x-amz-checksum-crc32".to_string(), "DUoRhQ==".to_string())],
        );
        for cuts in [vec![], (1..body.len()).collect::<Vec<_>>(), vec![30, 31]] {
            assert_eq!(decode_trailers(body, None, &cuts), Ok(expected.clone()));
        }
        assert_eq!(
            decode_trailers(b"0\r\n\r\n", None, &[]),
            Ok((vec![], vec![])),
            "no trailers"
        );
        for bad in [
            &b"0\r\nx-amz-checksum-crc32:DUoRhQ==\r\n"[..],
            b"0\r\nx-amz-checksum-crc32:DUoRhQ==\r\n\r\nmore",
        ] {
            assert_eq!(
                decode_trailers(bad, None, &[]),
                Err(ChunkedError::Malformed),
                "{:?}",
                String::from_utf8_lossy(bad)
            );
        }
        assert_eq!(
            decode_trailers(b"0\r\nno colon\r\n\r\n", None, &[]),
            Err(ChunkedError::MalformedTrailer)
        );
        let long = format!("0\r\nx:{}\r\n\r\n", "a".repeat(5000));
        assert_eq!(
            decode_trailers(long.as_bytes(), None, &[]),
            Err(ChunkedError::MalformedTrailer)
        );
    }

    #[test]
    fn signed_trailers_are_verified() {
        let key = test_signing_key();
        let trailer = "x-amz-checksum-crc32c:sOO8/Q==";
        let body = signed_trailer_body(&key, &[b"hello ", b"world"], trailer);
        let every_byte: Vec<usize> = (1..body.len()).collect();
        let (data, trailers) = decode_trailers(&body, verifier(), &every_byte).unwrap();
        assert_eq!(data, b"hello world");
        assert_eq!(
            trailers,
            [("x-amz-checksum-crc32c".to_string(), "sOO8/Q==".to_string())]
        );
        assert!(
            decode_trailers(&body, None, &[]).is_ok(),
            "without auth the signatures are not checked"
        );

        // A changed trailer value, a missing trailer signature.
        let text = String::from_utf8(body.clone()).unwrap();
        let changed = text.replace("sOO8/Q==", "AAAAAA==");
        assert_eq!(
            decode_trailers(changed.as_bytes(), verifier(), &[]),
            Err(ChunkedError::BadSignature)
        );
        let at = text.find("x-amz-trailer-signature").unwrap();
        let unsigned = format!("{}\r\n", &text[..at]);
        assert_eq!(
            decode_trailers(unsigned.as_bytes(), verifier(), &[]),
            Err(ChunkedError::BadSignature)
        );
        // The trailer signature chains from the final chunk's.
        let other = signed_trailer_body(&key, &[b"hello ", b"World"], trailer);
        let tail = &other[other.len() - 64 - 4..];
        let mut spliced = body[..body.len() - 64 - 4].to_vec();
        spliced.extend_from_slice(tail);
        assert_eq!(
            decode_trailers(&spliced, verifier(), &[]),
            Err(ChunkedError::BadSignature)
        );
    }
}
