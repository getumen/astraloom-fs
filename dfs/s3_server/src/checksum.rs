//! S3 additional checksums (flexible checksums): CRC32, CRC32C, CRC64NVME,
//! SHA1 and SHA256.
//!
//! A checksum is the base64 of the digest (a CRC big-endian). Every object
//! has one, stored with its metadata (`s3:checksum`): the one the client
//! sent, or CRC64NVME when it sent none, as S3 does. A multipart object's
//! checksum is either COMPOSITE, the checksum of the concatenated part
//! checksums suffixed `-<parts>`, or FULL_OBJECT (CRCs only), the parts'
//! CRCs combined into the CRC of the whole object.

use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use serde::{Deserialize, Serialize};
use sha1::Digest as _;
use std::collections::BTreeMap;

/// Attribute of an object (or of an upload's record) holding its checksum
/// (`Stored`, JSON).
pub const ATTR: &str = "s3:checksum";
/// Attribute of a part: the part's checksums (`{"CRC32": "<base64>"}`), the
/// one the client sent and the upload's algorithm.
pub const PART_ATTR: &str = "s3:part-checksums";
/// Attribute of a part, concatenated by CompleteMultipartUpload into the
/// object's list of parts: `[[number, size, "<checksum of the upload's
/// algorithm>"]]`.
pub const PARTS_ATTR: &str = "s3:parts";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Algorithm {
    Crc32,
    Crc32c,
    Crc64nvme,
    Sha1,
    Sha256,
}

impl Algorithm {
    pub const ALL: [Algorithm; 5] = [
        Algorithm::Crc32,
        Algorithm::Crc32c,
        Algorithm::Crc64nvme,
        Algorithm::Sha1,
        Algorithm::Sha256,
    ];

    /// The name S3 uses in XML and in x-amz-checksum-algorithm.
    pub fn name(self) -> &'static str {
        match self {
            Algorithm::Crc32 => "CRC32",
            Algorithm::Crc32c => "CRC32C",
            Algorithm::Crc64nvme => "CRC64NVME",
            Algorithm::Sha1 => "SHA1",
            Algorithm::Sha256 => "SHA256",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|a| a.name().eq_ignore_ascii_case(name.trim()))
    }

    /// The header that carries a checksum of this algorithm.
    pub fn header(self) -> &'static str {
        match self {
            Algorithm::Crc32 => "x-amz-checksum-crc32",
            Algorithm::Crc32c => "x-amz-checksum-crc32c",
            Algorithm::Crc64nvme => "x-amz-checksum-crc64nvme",
            Algorithm::Sha1 => "x-amz-checksum-sha1",
            Algorithm::Sha256 => "x-amz-checksum-sha256",
        }
    }

    /// Length of the digest in bytes.
    pub fn len(self) -> usize {
        match self {
            Algorithm::Crc32 | Algorithm::Crc32c => 4,
            Algorithm::Crc64nvme => 8,
            Algorithm::Sha1 => 20,
            Algorithm::Sha256 => 32,
        }
    }

    pub fn is_crc(self) -> bool {
        matches!(
            self,
            Algorithm::Crc32 | Algorithm::Crc32c | Algorithm::Crc64nvme
        )
    }

    /// The type of a multipart object's checksum when the upload names none.
    pub fn default_type(self) -> ChecksumType {
        match self {
            Algorithm::Crc64nvme => ChecksumType::FullObject,
            _ => ChecksumType::Composite,
        }
    }

    /// Whether S3 allows this algorithm with `kind` for multipart uploads:
    /// FULL_OBJECT needs a CRC, and CRC64NVME is FULL_OBJECT only.
    pub fn supports(self, kind: ChecksumType) -> bool {
        match kind {
            ChecksumType::FullObject => self.is_crc(),
            ChecksumType::Composite => self != Algorithm::Crc64nvme,
        }
    }

    pub fn hasher(self) -> Hasher {
        match self {
            Algorithm::Crc32 => Hasher::Crc32(crc32fast::Hasher::new()),
            Algorithm::Crc32c => Hasher::Crc32c(0),
            Algorithm::Crc64nvme => Hasher::Crc64nvme(crc64fast_nvme::Digest::new()),
            Algorithm::Sha1 => Hasher::Sha1(sha1::Sha1::new()),
            Algorithm::Sha256 => Hasher::Sha256(sha2::Sha256::new()),
        }
    }

    /// The digest of `data`.
    #[cfg(test)]
    pub fn digest(self, data: &[u8]) -> Vec<u8> {
        let mut h = self.hasher();
        h.update(data);
        h.finish()
    }

    /// The reflected polynomial of a CRC.
    fn crc_poly(self) -> Option<(u64, u32)> {
        match self {
            Algorithm::Crc32 => Some((0xEDB8_8320, 32)),
            Algorithm::Crc32c => Some((0x82F6_3B78, 32)),
            Algorithm::Crc64nvme => Some((0x9A6C_9329_AC4B_C9B5, 64)),
            _ => None,
        }
    }

    /// The CRC of `a` followed by `b`, from the CRC of each (big-endian
    /// digests) and the length of `b`. None unless this is a CRC.
    pub fn combine(self, a: &[u8], b: &[u8], b_len: u64) -> Option<Vec<u8>> {
        let (poly, width) = self.crc_poly()?;
        let value = |d: &[u8]| d.iter().fold(0u64, |v, &x| (v << 8) | x as u64);
        let crc = crc_combine(poly, width, value(a), value(b), b_len);
        let bytes = crc.to_be_bytes();
        Some(bytes[8 - self.len()..].to_vec())
    }
}

/// A checksum being computed.
pub enum Hasher {
    Crc32(crc32fast::Hasher),
    Crc32c(u32),
    Crc64nvme(crc64fast_nvme::Digest),
    Sha1(sha1::Sha1),
    Sha256(sha2::Sha256),
}

impl Hasher {
    pub fn update(&mut self, data: &[u8]) {
        match self {
            Hasher::Crc32(h) => h.update(data),
            Hasher::Crc32c(c) => *c = crc32c::crc32c_append(*c, data),
            Hasher::Crc64nvme(h) => h.write(data),
            Hasher::Sha1(h) => h.update(data),
            Hasher::Sha256(h) => h.update(data),
        }
    }

    pub fn finish(self) -> Vec<u8> {
        match self {
            Hasher::Crc32(h) => h.finalize().to_be_bytes().to_vec(),
            Hasher::Crc32c(c) => c.to_be_bytes().to_vec(),
            Hasher::Crc64nvme(h) => h.sum64().to_be_bytes().to_vec(),
            Hasher::Sha1(h) => h.finalize().to_vec(),
            Hasher::Sha256(h) => h.finalize().to_vec(),
        }
    }
}

/// GF(2) matrix times vector (zlib's crc32_combine, for any reflected CRC
/// whose initial value equals its final XOR, as all three here do).
fn gf2_times(mat: &[u64], mut vec: u64) -> u64 {
    let mut sum = 0;
    let mut i = 0;
    while vec != 0 {
        if vec & 1 != 0 {
            sum ^= mat[i];
        }
        vec >>= 1;
        i += 1;
    }
    sum
}

fn gf2_square(square: &mut [u64], mat: &[u64]) {
    for n in 0..mat.len() {
        square[n] = gf2_times(mat, mat[n]);
    }
}

fn crc_combine(poly: u64, width: u32, crc1: u64, crc2: u64, mut len2: u64) -> u64 {
    if len2 == 0 {
        return crc1;
    }
    let w = width as usize;
    let mut even = vec![0u64; w];
    let mut odd = vec![0u64; w];
    // The operator for one zero bit.
    odd[0] = poly;
    for (n, row) in odd.iter_mut().enumerate().skip(1) {
        *row = 1 << (n - 1);
    }
    gf2_square(&mut even, &odd); // two zero bits
    gf2_square(&mut odd, &even); // four
    let mut crc1 = crc1;
    loop {
        gf2_square(&mut even, &odd); // one zero byte, then 4, 16, ...
        if len2 & 1 != 0 {
            crc1 = gf2_times(&even, crc1);
        }
        len2 >>= 1;
        if len2 == 0 {
            break;
        }
        gf2_square(&mut odd, &even);
        if len2 & 1 != 0 {
            crc1 = gf2_times(&odd, crc1);
        }
        len2 >>= 1;
        if len2 == 0 {
            break;
        }
    }
    crc1 ^ crc2
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChecksumType {
    #[serde(rename = "FULL_OBJECT")]
    FullObject,
    #[serde(rename = "COMPOSITE")]
    Composite,
}

impl ChecksumType {
    pub fn name(self) -> &'static str {
        match self {
            ChecksumType::FullObject => "FULL_OBJECT",
            ChecksumType::Composite => "COMPOSITE",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        [ChecksumType::FullObject, ChecksumType::Composite]
            .into_iter()
            .find(|t| t.name().eq_ignore_ascii_case(name.trim()))
    }
}

/// The checksum of an object, or (without a value) the one an upload will
/// give its object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stored {
    pub algorithm: Algorithm,
    #[serde(rename = "type")]
    pub kind: ChecksumType,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
}

impl Stored {
    pub fn of(attributes: &std::collections::HashMap<String, String>) -> Option<Stored> {
        attributes
            .get(ATTR)
            .and_then(|v| serde_json::from_str(v).ok())
    }

    pub fn to_attribute(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    /// The response headers that report this checksum.
    pub fn headers(&self) -> Vec<(&'static str, String)> {
        let mut h = Vec::new();
        if let Some(v) = &self.value {
            h.push((self.algorithm.header(), v.clone()));
            h.push(("x-amz-checksum-type", self.kind.name().to_string()));
        }
        h
    }

    /// The XML elements that report this checksum.
    pub fn fields(&self) -> ChecksumFields {
        let mut f = ChecksumFields::default();
        if let Some(v) = &self.value {
            f.set(self.algorithm, v.clone());
            f.checksum_type = Some(self.kind.name().to_string());
        }
        f
    }
}

/// The checksum elements of an S3 XML document (`ChecksumCRC32`, ...,
/// `ChecksumType`): at most one checksum is set.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChecksumFields {
    #[serde(rename = "ChecksumCRC32", skip_serializing_if = "Option::is_none")]
    pub crc32: Option<String>,
    #[serde(rename = "ChecksumCRC32C", skip_serializing_if = "Option::is_none")]
    pub crc32c: Option<String>,
    #[serde(rename = "ChecksumCRC64NVME", skip_serializing_if = "Option::is_none")]
    pub crc64nvme: Option<String>,
    #[serde(rename = "ChecksumSHA1", skip_serializing_if = "Option::is_none")]
    pub sha1: Option<String>,
    #[serde(rename = "ChecksumSHA256", skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(rename = "ChecksumType", skip_serializing_if = "Option::is_none")]
    pub checksum_type: Option<String>,
}

impl ChecksumFields {
    fn slot(&mut self, a: Algorithm) -> &mut Option<String> {
        match a {
            Algorithm::Crc32 => &mut self.crc32,
            Algorithm::Crc32c => &mut self.crc32c,
            Algorithm::Crc64nvme => &mut self.crc64nvme,
            Algorithm::Sha1 => &mut self.sha1,
            Algorithm::Sha256 => &mut self.sha256,
        }
    }

    pub fn set(&mut self, a: Algorithm, value: String) {
        *self.slot(a) = Some(value);
    }

    /// The checksums given, by algorithm.
    pub fn given(&self) -> Vec<(Algorithm, String)> {
        let mut copy = self.clone();
        Algorithm::ALL
            .into_iter()
            .filter_map(|a| copy.slot(a).take().map(|v| (a, v)))
            .collect()
    }
}

/// Defines an S3 XML struct with the checksum elements (`ChecksumCRC32`,
/// ..., `ChecksumType`) after its own: quick-xml cannot flatten a struct
/// into another. `with_checksums` sets them, `checksums` reads them.
macro_rules! xml_with_checksums {
    ($(#[$m:meta])* pub struct $name:ident { $($(#[$fm:meta])* pub $f:ident : $t:ty,)* }) => {
        $(#[$m])*
        pub struct $name {
            $($(#[$fm])* pub $f: $t,)*
            #[serde(rename = "ChecksumCRC32", default, skip_serializing_if = "Option::is_none")]
            pub checksum_crc32: Option<String>,
            #[serde(rename = "ChecksumCRC32C", default, skip_serializing_if = "Option::is_none")]
            pub checksum_crc32c: Option<String>,
            #[serde(rename = "ChecksumCRC64NVME", default, skip_serializing_if = "Option::is_none")]
            pub checksum_crc64nvme: Option<String>,
            #[serde(rename = "ChecksumSHA1", default, skip_serializing_if = "Option::is_none")]
            pub checksum_sha1: Option<String>,
            #[serde(rename = "ChecksumSHA256", default, skip_serializing_if = "Option::is_none")]
            pub checksum_sha256: Option<String>,
            #[serde(rename = "ChecksumType", default, skip_serializing_if = "Option::is_none")]
            pub checksum_type: Option<String>,
        }

        #[allow(dead_code)]
        impl $name {
            pub fn with_checksums(mut self, f: $crate::checksum::ChecksumFields) -> Self {
                self.checksum_crc32 = f.crc32;
                self.checksum_crc32c = f.crc32c;
                self.checksum_crc64nvme = f.crc64nvme;
                self.checksum_sha1 = f.sha1;
                self.checksum_sha256 = f.sha256;
                self.checksum_type = f.checksum_type;
                self
            }

            pub fn checksums(&self) -> $crate::checksum::ChecksumFields {
                $crate::checksum::ChecksumFields {
                    crc32: self.checksum_crc32.clone(),
                    crc32c: self.checksum_crc32c.clone(),
                    crc64nvme: self.checksum_crc64nvme.clone(),
                    sha1: self.checksum_sha1.clone(),
                    sha256: self.checksum_sha256.clone(),
                    checksum_type: self.checksum_type.clone(),
                }
            }
        }
    };
}
pub(crate) use xml_with_checksums;

pub fn invalid_request(message: &str, resource: &str) -> Response {
    crate::objects::error(StatusCode::BAD_REQUEST, "InvalidRequest", message, resource)
}

pub fn bad_digest(algorithm: Algorithm, resource: &str) -> Response {
    crate::objects::error(
        StatusCode::BAD_REQUEST,
        "BadDigest",
        &format!(
            "The {} you specified did not match the calculated checksum.",
            algorithm.name()
        ),
        resource,
    )
}

/// A checksum value (base64) of `algorithm`, decoded; None unless it is a
/// digest of the right length.
pub fn decode(algorithm: Algorithm, value: &str) -> Option<Vec<u8>> {
    B64.decode(value.trim())
        .ok()
        .filter(|d| d.len() == algorithm.len())
}

pub fn encode(digest: &[u8]) -> String {
    B64.encode(digest)
}

/// Where the checksum a request declares for its body is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expected {
    /// In its header: the digest.
    Header(Vec<u8>),
    /// In a trailer of its aws-chunked body.
    Trailer,
}

/// The checksum a PutObject or UploadPart declares for its body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Declared {
    pub algorithm: Algorithm,
    pub expected: Expected,
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

/// The checksum a PutObject or UploadPart declares, from its
/// `x-amz-checksum-<algorithm>` header or its `x-amz-trailer`, checked
/// against `x-amz-sdk-checksum-algorithm`.
pub fn declared(headers: &HeaderMap, resource: &str) -> Result<Option<Declared>, Response> {
    let in_headers: Vec<Algorithm> = Algorithm::ALL
        .into_iter()
        .filter(|a| headers.contains_key(a.header()))
        .collect();
    if in_headers.len() > 1 {
        return Err(invalid_request(
            "Expecting a single x-amz-checksum- header. Multiple checksum Types are not allowed.",
            resource,
        ));
    }
    let trailer = match header(headers, "x-amz-trailer") {
        None => None,
        Some(name) => {
            let name = name.trim();
            match Algorithm::ALL
                .into_iter()
                .find(|a| a.header().eq_ignore_ascii_case(name))
            {
                Some(a) => Some(a),
                None => {
                    return Err(invalid_request(
                        "The value specified in the x-amz-trailer header is not supported",
                        resource,
                    ))
                }
            }
        }
    };
    let declared = match (in_headers.first(), trailer) {
        (Some(_), Some(_)) => {
            return Err(invalid_request(
                "Expecting a single x-amz-checksum- header",
                resource,
            ))
        }
        (Some(&a), None) => {
            let value = header(headers, a.header()).unwrap_or_default();
            let Some(digest) = decode(a, value) else {
                return Err(invalid_request(
                    &format!("Value for {} header is invalid.", a.header()),
                    resource,
                ));
            };
            Some(Declared {
                algorithm: a,
                expected: Expected::Header(digest),
            })
        }
        (None, Some(a)) => Some(Declared {
            algorithm: a,
            expected: Expected::Trailer,
        }),
        (None, None) => None,
    };
    if let Some(sdk) = header(headers, "x-amz-sdk-checksum-algorithm") {
        let Some(sdk) = Algorithm::parse(sdk) else {
            return Err(invalid_request(
                "Checksum algorithm provided is unsupported. Please try again with any of the valid types: [CRC32, CRC32C, CRC64NVME, SHA1, SHA256]",
                resource,
            ));
        };
        match &declared {
            None => {
                return Err(invalid_request(
                    "x-amz-sdk-checksum-algorithm specified, but no corresponding x-amz-checksum-* or x-amz-trailer headers were found.",
                    resource,
                ))
            }
            Some(d) if d.algorithm != sdk => {
                return Err(invalid_request(
                    &format!(
                        "Value for x-amz-sdk-checksum-algorithm header is invalid: {} does not match the checksum given ({}).",
                        sdk.name(),
                        d.algorithm.name()
                    ),
                    resource,
                ))
            }
            Some(_) => {}
        }
    }
    Ok(declared)
}

/// The checksums of a body being computed: the declared one (to verify) and
/// those to store.
pub struct Computing {
    hashers: Vec<(Algorithm, Hasher)>,
}

impl Computing {
    pub fn new(algorithms: &[Algorithm]) -> Self {
        let mut algorithms = algorithms.to_vec();
        algorithms.sort();
        algorithms.dedup();
        Computing {
            hashers: algorithms.into_iter().map(|a| (a, a.hasher())).collect(),
        }
    }

    pub fn update(&mut self, data: &[u8]) {
        for (_, h) in &mut self.hashers {
            h.update(data);
        }
    }

    pub fn finish(self) -> BTreeMap<Algorithm, Vec<u8>> {
        self.hashers
            .into_iter()
            .map(|(a, h)| (a, h.finish()))
            .collect()
    }
}

/// Checks the body's checksums against the declared one: its header, or
/// the trailer of the same name among `trailers`.
pub fn verify(
    declared: &Declared,
    computed: &BTreeMap<Algorithm, Vec<u8>>,
    trailers: Option<&HeaderMap>,
    resource: &str,
) -> Result<(), Response> {
    let expected = match &declared.expected {
        Expected::Header(digest) => digest.clone(),
        Expected::Trailer => {
            let name = declared.algorithm.header();
            let Some(value) = trailers.and_then(|t| header(t, name)) else {
                return Err(crate::objects::error(
                    StatusCode::BAD_REQUEST,
                    "MalformedTrailerError",
                    &format!("The request is missing the trailer {} it declared.", name),
                    resource,
                ));
            };
            decode(declared.algorithm, value).ok_or_else(|| {
                invalid_request(&format!("Value for {} trailer is invalid.", name), resource)
            })?
        }
    };
    if computed.get(&declared.algorithm) != Some(&expected) {
        return Err(bad_digest(declared.algorithm, resource));
    }
    Ok(())
}

/// The COMPOSITE checksum of parts with these checksums (digests): the
/// checksum of their concatenation, `-<parts>`.
pub fn composite(algorithm: Algorithm, parts: &[Vec<u8>]) -> String {
    let mut h = algorithm.hasher();
    for p in parts {
        h.update(p);
    }
    format!("{}-{}", encode(&h.finish()), parts.len())
}

/// The FULL_OBJECT CRC of parts with these CRCs (digests) and sizes.
pub fn full_object(algorithm: Algorithm, parts: &[(Vec<u8>, u64)]) -> Option<String> {
    let mut iter = parts.iter();
    let (first, _) = iter.next()?;
    let mut crc = first.clone();
    for (next, size) in iter {
        crc = algorithm.combine(&crc, next, *size)?;
    }
    Some(encode(&crc))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b64(a: Algorithm, data: &[u8]) -> String {
        encode(&a.digest(data))
    }

    /// The "Hello world" vectors of the AWS SDKs' flexible-checksum tests
    /// (smithy's httpChecksum compliance tests).
    #[test]
    fn test_aws_hello_world_vectors() {
        let d = b"Hello world";
        assert_eq!(b64(Algorithm::Crc32, d), "i9aeUg==");
        assert_eq!(b64(Algorithm::Crc32c, d), "crUfeA==");
        assert_eq!(b64(Algorithm::Crc64nvme, d), "OOJZ0D8xKts=");
        assert_eq!(b64(Algorithm::Sha1, d), "e1AsOh9IyGCa4hLN+2Od7jlnP14=");
        assert_eq!(
            b64(Algorithm::Sha256, d),
            "ZOyIygCyaOW6GjVnihtTFtIS9PNmskdyMlNKiuyjfzw="
        );
    }

    /// The check values of the CRC catalogue ("123456789") and the empty
    /// input.
    #[test]
    fn test_catalogue_check_values() {
        let d = b"123456789";
        assert_eq!(Algorithm::Crc32.digest(d), 0xCBF4_3926u32.to_be_bytes());
        assert_eq!(Algorithm::Crc32c.digest(d), 0xE306_9283u32.to_be_bytes());
        assert_eq!(
            Algorithm::Crc64nvme.digest(d),
            0xAE8B_1486_0A79_9888u64.to_be_bytes()
        );
        assert_eq!(b64(Algorithm::Crc32, b""), "AAAAAA==");
        assert_eq!(b64(Algorithm::Crc64nvme, b""), "AAAAAAAAAAA=");
        assert_eq!(
            b64(Algorithm::Sha256, b""),
            "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="
        );
    }

    #[test]
    fn test_combined_crcs_are_the_crc_of_the_whole() {
        let data: Vec<u8> = (0..5000u32).map(|i| (i * 31 % 251) as u8).collect();
        for a in [Algorithm::Crc32, Algorithm::Crc32c, Algorithm::Crc64nvme] {
            for cuts in [vec![0, 5000], vec![0, 1, 5000], vec![0, 17, 17, 4096, 5000]] {
                let parts: Vec<(Vec<u8>, u64)> = cuts
                    .windows(2)
                    .map(|w| {
                        let p = &data[w[0]..w[1]];
                        (a.digest(p), p.len() as u64)
                    })
                    .collect();
                assert_eq!(
                    full_object(a, &parts).unwrap(),
                    b64(a, &data),
                    "{a:?} cut at {cuts:?}"
                );
            }
        }
        assert!(Algorithm::Sha256.combine(&[0; 32], &[0; 32], 1).is_none());
    }

    #[test]
    fn test_composite_is_the_checksum_of_the_part_checksums() {
        let parts = [b"part one".to_vec(), b"part two".to_vec()];
        for a in Algorithm::ALL {
            let digests: Vec<Vec<u8>> = parts.iter().map(|p| a.digest(p)).collect();
            let expected = format!("{}-2", b64(a, &digests.concat()));
            assert_eq!(composite(a, &digests), expected);
        }
        // Computed independently (Python: zlib.crc32 of the two CRCs).
        let crcs: Vec<Vec<u8>> = parts.iter().map(|p| Algorithm::Crc32.digest(p)).collect();
        assert_eq!(
            composite(Algorithm::Crc32, &crcs),
            format!(
                "{}-2",
                encode(&crc32fast::hash(&crcs.concat()).to_be_bytes())
            )
        );
    }

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(
                k.parse::<axum::http::HeaderName>().unwrap(),
                v.parse().unwrap(),
            );
        }
        h
    }

    #[test]
    fn test_declared_checksums() {
        let d = |pairs: &[(&str, &str)]| declared(&headers(pairs), "/b/k");
        assert_eq!(d(&[]).unwrap(), None);
        assert_eq!(
            d(&[("x-amz-checksum-crc32", "i9aeUg==")]).unwrap(),
            Some(Declared {
                algorithm: Algorithm::Crc32,
                expected: Expected::Header(Algorithm::Crc32.digest(b"Hello world")),
            })
        );
        assert_eq!(
            d(&[
                ("x-amz-trailer", "x-amz-checksum-crc64nvme"),
                ("x-amz-sdk-checksum-algorithm", "crc64nvme")
            ])
            .unwrap(),
            Some(Declared {
                algorithm: Algorithm::Crc64nvme,
                expected: Expected::Trailer,
            })
        );
        let refused = |pairs: &[(&str, &str)]| d(pairs).unwrap_err().status();
        // Two checksums, a value of the wrong length or not base64, an
        // algorithm without its checksum or naming another, an unknown one.
        for bad in [
            &[
                ("x-amz-checksum-crc32", "i9aeUg=="),
                ("x-amz-checksum-crc32c", "crUfeA=="),
            ][..],
            &[("x-amz-checksum-crc32", "OOJZ0D8xKts=")],
            &[("x-amz-checksum-sha1", "not base64!")],
            &[("x-amz-sdk-checksum-algorithm", "CRC32")],
            &[
                ("x-amz-sdk-checksum-algorithm", "CRC32C"),
                ("x-amz-checksum-crc32", "i9aeUg=="),
            ],
            &[
                ("x-amz-sdk-checksum-algorithm", "MD5"),
                ("x-amz-checksum-crc32", "i9aeUg=="),
            ],
            &[("x-amz-trailer", "x-amz-meta-foo")],
        ] {
            assert_eq!(refused(bad), StatusCode::BAD_REQUEST, "{bad:?}");
        }
    }

    #[test]
    fn test_verify_compares_the_header_or_the_trailer() {
        let computed = Computing::new(&[Algorithm::Crc32, Algorithm::Crc64nvme]);
        let mut c = computed;
        c.update(b"Hello ");
        c.update(b"world");
        let computed = c.finish();
        let header = |v: &str| Declared {
            algorithm: Algorithm::Crc32,
            expected: Expected::Header(decode(Algorithm::Crc32, v).unwrap()),
        };
        assert!(verify(&header("i9aeUg=="), &computed, None, "/k").is_ok());
        let err = verify(&header("AAAAAA=="), &computed, None, "/k").unwrap_err();
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);

        let trailer = Declared {
            algorithm: Algorithm::Crc64nvme,
            expected: Expected::Trailer,
        };
        let t = headers(&[("x-amz-checksum-crc64nvme", "OOJZ0D8xKts=")]);
        assert!(verify(&trailer, &computed, Some(&t), "/k").is_ok());
        let t = headers(&[("x-amz-checksum-crc64nvme", "AAAAAAAAAAA=")]);
        assert!(verify(&trailer, &computed, Some(&t), "/k").is_err());
        assert!(
            verify(&trailer, &computed, None, "/k").is_err(),
            "a declared trailer that never came"
        );
    }

    #[test]
    fn test_stored_round_trips_and_names_its_type() {
        let s = Stored {
            algorithm: Algorithm::Crc32c,
            kind: ChecksumType::Composite,
            value: Some("abc=-2".into()),
        };
        let attrs = std::collections::HashMap::from([(ATTR.to_string(), s.to_attribute())]);
        assert_eq!(Stored::of(&attrs), Some(s.clone()));
        assert!(s.to_attribute().contains("\"CRC32C\""));
        assert!(s.to_attribute().contains("\"COMPOSITE\""));
        assert_eq!(
            s.headers(),
            [
                ("x-amz-checksum-crc32c", "abc=-2".to_string()),
                ("x-amz-checksum-type", "COMPOSITE".to_string())
            ]
        );
        assert!(Algorithm::Crc64nvme.supports(ChecksumType::FullObject));
        assert!(!Algorithm::Crc64nvme.supports(ChecksumType::Composite));
        assert!(!Algorithm::Sha256.supports(ChecksumType::FullObject));
    }
}
