//! Encryption of stored objects. Each write has a data key of its own, wrapped
//! by the master key together with the name of the object, and encrypts its data
//! in segments. A segment is authenticated with its number and with whether it
//! is the last one. So stored bytes are decrypted only as what they were written
//! as: they do not pass for another object's, nor in another order, nor with
//! their end cut off.

use crate::auth::AuthError;
use aes_gcm::{
    aead::{Aead, AeadInPlace, KeyInit, Payload},
    Aes256Gcm, Nonce, Tag,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use rand::RngExt;
use zeroize::Zeroizing;

/// Bytes of the nonce before the ciphertext of a segment.
pub const NONCE_LEN: usize = 12;
const TAG_LEN: usize = 16;
/// Bytes a segment adds to its plaintext: the nonce before it and the tag
/// after it.
pub const SEGMENT_OVERHEAD: usize = NONCE_LEN + TAG_LEN;

pub struct SseManager {
    kek: Zeroizing<[u8; 32]>,
}

impl SseManager {
    pub fn new(kek: [u8; 32]) -> Self {
        Self {
            kek: Zeroizing::new(kek),
        }
    }

    fn cipher(key: &[u8]) -> Result<Aes256Gcm, AuthError> {
        Aes256Gcm::new_from_slice(key)
            .map_err(|e| AuthError::InternalError(format!("Invalid key: {}", e)))
    }

    /// A new data key for one write of `object` (its path).
    pub fn data_key(&self, object: &str) -> Result<DataKey, AuthError> {
        let mut dek = Zeroizing::new([0u8; 32]);
        rand::rng().fill(dek.as_mut());
        let mut nonce = [0u8; NONCE_LEN];
        rand::rng().fill(&mut nonce);
        let payload = Payload {
            msg: dek.as_ref(),
            aad: object.as_bytes(),
        };
        let encrypted = Self::cipher(self.kek.as_ref())?
            .encrypt(Nonce::from_slice(&nonce), payload)
            .map_err(|e| AuthError::InternalError(format!("DEK encryption failed: {}", e)))?;
        Ok(DataKey {
            cipher: Self::cipher(dek.as_ref())?,
            // [12-byte nonce][ciphertext][16-byte tag]
            wrapped: STANDARD.encode([&nonce[..], &encrypted].concat()),
        })
    }

    /// The data key that `data_key` made for a write of `object`, from its
    /// `wrapped`. It fails for another object.
    pub fn unwrap_key(&self, wrapped: &str, object: &str) -> Result<DataKey, AuthError> {
        let blob = STANDARD
            .decode(wrapped)
            .map_err(|e| AuthError::InvalidToken(format!("Invalid base64 DEK: {}", e)))?;
        if blob.len() != 32 + SEGMENT_OVERHEAD {
            return Err(AuthError::InvalidToken(
                "Encrypted DEK has the wrong length".to_string(),
            ));
        }
        let (nonce, encrypted) = blob.split_at(NONCE_LEN);
        let payload = Payload {
            msg: encrypted,
            aad: object.as_bytes(),
        };
        let dek = Self::cipher(self.kek.as_ref())?
            .decrypt(Nonce::from_slice(nonce), payload)
            .map_err(|e| AuthError::InvalidToken(format!("DEK decryption failed: {}", e)))?;
        let dek = Zeroizing::new(dek);
        Ok(DataKey {
            cipher: Self::cipher(&dek)?,
            wrapped: wrapped.to_string(),
        })
    }
}

/// A data key (DEK): it encrypts the segments of one write, each with its own
/// random nonce, and is stored `wrapped` (see `SseManager::unwrap_key`).
pub struct DataKey {
    cipher: Aes256Gcm,
    pub wrapped: String,
}

/// What a segment is authenticated with, besides its data.
fn place(index: u64, last: bool) -> [u8; 9] {
    let mut place = [0; 9];
    place[..8].copy_from_slice(&index.to_be_bytes());
    place[8] = last.into();
    place
}

impl DataKey {
    /// Encrypts in place a segment buffer of NONCE_LEN reserved bytes and
    /// then the plaintext: it becomes [12-byte nonce][ciphertext][16-byte
    /// tag], what `open` reads. `index` is the number of the segment among
    /// those of this key, and `last` whether it is the last of them.
    pub fn seal(&self, segment: &mut Vec<u8>, index: u64, last: bool) -> Result<(), AuthError> {
        if segment.len() < NONCE_LEN {
            return Err(AuthError::InternalError(
                "segment without room for its nonce".into(),
            ));
        }
        let mut nonce = [0u8; NONCE_LEN];
        rand::rng().fill(&mut nonce);
        let tag = self
            .cipher
            .encrypt_in_place_detached(
                Nonce::from_slice(&nonce),
                &place(index, last),
                &mut segment[NONCE_LEN..],
            )
            .map_err(|e| AuthError::InternalError(format!("Data encryption failed: {}", e)))?;
        segment[..NONCE_LEN].copy_from_slice(&nonce);
        segment.extend_from_slice(&tag);
        Ok(())
    }

    /// Decrypts in place what `seal` made with the same `index` and `last`.
    /// The plaintext is then `segment` without NONCE_LEN bytes at its begin
    /// and without the tag at its end.
    pub fn open(&self, segment: &mut [u8], index: u64, last: bool) -> Result<(), AuthError> {
        if segment.len() < SEGMENT_OVERHEAD {
            return Err(AuthError::InvalidToken("Segment too short".to_string()));
        }
        let (nonce, rest) = segment.split_at_mut(NONCE_LEN);
        let (data, tag) = rest.split_at_mut(rest.len() - TAG_LEN);
        self.cipher
            .decrypt_in_place_detached(
                Nonce::from_slice(nonce),
                &place(index, last),
                data,
                Tag::from_slice(tag),
            )
            .map_err(|e| AuthError::InvalidToken(format!("Data decryption failed: {}", e)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OBJECT: &str = "/bucket/key";

    fn seal(key: &DataKey, plain: &[u8], index: u64, last: bool) -> Vec<u8> {
        let mut segment = vec![0; NONCE_LEN];
        segment.extend_from_slice(plain);
        key.seal(&mut segment, index, last).unwrap();
        assert_eq!(segment.len(), plain.len() + SEGMENT_OVERHEAD);
        segment
    }

    fn open(key: &DataKey, sealed: &[u8], index: u64, last: bool) -> Option<Vec<u8>> {
        let mut segment = sealed.to_vec();
        key.open(&mut segment, index, last).ok()?;
        Some(segment[NONCE_LEN..segment.len() - TAG_LEN].to_vec())
    }

    #[test]
    fn test_encrypt_decrypt_roundtrip() {
        let mgr = SseManager::new([42; 32]);
        let key = mgr.data_key(OBJECT).unwrap();
        for plain in [&b"hello world secret data"[..], b""] {
            let sealed = seal(&key, plain, 0, true);
            assert!(!sealed.windows(5).any(|w| w == b"hello"));
            let read = mgr.unwrap_key(&key.wrapped, OBJECT).unwrap();
            assert_eq!(open(&read, &sealed, 0, true).unwrap(), plain);
        }
    }

    #[test]
    fn test_a_data_key_belongs_to_one_object() {
        let mgr = SseManager::new([42; 32]);
        let key = mgr.data_key(OBJECT).unwrap();
        assert!(mgr.unwrap_key(&key.wrapped, OBJECT).is_ok());
        for other in ["/bucket/key2", "/bucket/ke", "/other/key", ""] {
            assert!(mgr.unwrap_key(&key.wrapped, other).is_err(), "{other}");
        }
    }

    #[test]
    fn test_a_segment_is_read_only_in_its_place() {
        let key = SseManager::new([3; 32]).data_key(OBJECT).unwrap();
        let (a, b) = (seal(&key, b"same", 0, false), seal(&key, b"same", 1, true));
        assert_ne!(a[..NONCE_LEN], b[..NONCE_LEN], "each has its own nonce");
        for index in 0..3 {
            for last in [false, true] {
                let read = |segment| open(&key, segment, index, last).is_some();
                assert_eq!(read(&a), (index, last) == (0, false));
                assert_eq!(read(&b), (index, last) == (1, true));
            }
        }
        let other = SseManager::new([3; 32]).data_key(OBJECT).unwrap();
        assert!(open(&other, &a, 0, false).is_none(), "of another write");
    }

    #[test]
    fn test_wrong_kek_fails() {
        let key = SseManager::new([1; 32]).data_key(OBJECT).unwrap();
        let other = SseManager::new([2; 32]);
        assert!(other.unwrap_key(&key.wrapped, OBJECT).is_err());
    }

    #[test]
    fn test_changed_bytes_are_rejected() {
        let mgr = SseManager::new([7; 32]);
        let key = mgr.data_key(OBJECT).unwrap();
        let sealed = seal(&key, b"sensitive", 0, true);
        for i in 0..sealed.len() {
            let mut changed = sealed.clone();
            changed[i] ^= 0xff;
            assert!(open(&key, &changed, 0, true).is_none(), "byte {i}");
            assert!(open(&key, &sealed[..i], 0, true).is_none(), "{i} bytes");
        }
        let blob = STANDARD.decode(&key.wrapped).unwrap();
        for i in 0..blob.len() {
            let mut changed = blob.clone();
            changed[i] ^= 0xff;
            for blob in [&changed[..], &blob[..i]] {
                let wrapped = STANDARD.encode(blob);
                assert!(mgr.unwrap_key(&wrapped, OBJECT).is_err(), "{i}");
            }
        }
    }
}
