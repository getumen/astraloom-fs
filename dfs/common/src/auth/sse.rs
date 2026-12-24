use crate::auth::AuthError;
use aes_gcm::{
    aead::{Aead, AeadInPlace, KeyInit},
    Aes256Gcm, Nonce,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use rand::RngExt;
use zeroize::Zeroizing;

pub struct SseManager {
    kek: Zeroizing<[u8; 32]>,
}

impl SseManager {
    pub fn new(kek: [u8; 32]) -> Self {
        Self {
            kek: Zeroizing::new(kek),
        }
    }

    /// A new data key for the segments of one write.
    pub fn data_key(&self) -> Result<DataKey, AuthError> {
        // Generate a random 256-bit DEK
        let mut dek = Zeroizing::new([0u8; 32]);
        rand::rng().fill(dek.as_mut());
        let cipher = Aes256Gcm::new_from_slice(dek.as_ref())
            .map_err(|e| AuthError::InternalError(format!("Invalid DEK: {}", e)))?;

        // Encrypt DEK with KEK
        let kek_cipher = Aes256Gcm::new_from_slice(self.kek.as_ref())
            .map_err(|e| AuthError::InternalError(format!("Invalid KEK: {}", e)))?;

        let mut kek_nonce_bytes = [0u8; 12];
        rand::rng().fill(&mut kek_nonce_bytes);
        let kek_nonce = Nonce::from_slice(&kek_nonce_bytes);

        let encrypted_dek = kek_cipher
            .encrypt(kek_nonce, dek.as_ref())
            .map_err(|e| AuthError::InternalError(format!("DEK encryption failed: {}", e)))?;

        // Format: [12-byte nonce][ciphertext]
        let mut dek_blob = Vec::with_capacity(12 + encrypted_dek.len());
        dek_blob.extend_from_slice(&kek_nonce_bytes);
        dek_blob.extend_from_slice(&encrypted_dek);

        Ok(DataKey {
            cipher,
            wrapped: STANDARD.encode(dek_blob),
        })
    }

    /// Decrypts segment number `index` of its data key (see DataKey::seal).
    pub fn decrypt_object(
        &self,
        ciphertext: &[u8],
        dek_b64: &str,
        index: u64,
    ) -> Result<Vec<u8>, AuthError> {
        // Decode and decrypt DEK
        let dek_blob = STANDARD
            .decode(dek_b64)
            .map_err(|e| AuthError::InvalidToken(format!("Invalid base64 DEK: {}", e)))?;

        if dek_blob.len() < 60 {
            return Err(AuthError::InvalidToken(
                "Encrypted DEK too short".to_string(),
            ));
        }

        let (kek_nonce_bytes, encrypted_dek) = dek_blob.split_at(12);
        let kek_nonce = Nonce::from_slice(kek_nonce_bytes);

        let kek_cipher = Aes256Gcm::new_from_slice(self.kek.as_ref())
            .map_err(|e| AuthError::InternalError(format!("Invalid KEK: {}", e)))?;

        let dek = Zeroizing::new(
            kek_cipher
                .decrypt(kek_nonce, encrypted_dek)
                .map_err(|e| AuthError::InvalidToken(format!("DEK decryption failed: {}", e)))?,
        );

        if dek.len() != 32 {
            return Err(AuthError::InternalError(
                "Decrypted DEK has wrong length".into(),
            ));
        }

        // Decrypt data with DEK
        if ciphertext.len() < 28 {
            return Err(AuthError::InvalidToken("Ciphertext too short".to_string()));
        }

        let (data_nonce_bytes, data_ciphertext) = ciphertext.split_at(12);
        let data_nonce = Nonce::from_slice(data_nonce_bytes);

        let data_cipher = Aes256Gcm::new_from_slice(&dek)
            .map_err(|e| AuthError::InternalError(format!("Invalid DEK: {}", e)))?;

        let aad = index.to_be_bytes();
        let plaintext = data_cipher
            .decrypt(
                data_nonce,
                aes_gcm::aead::Payload {
                    msg: data_ciphertext,
                    aad: &aad,
                },
            )
            .map_err(|e| AuthError::InvalidToken(format!("Data decryption failed: {}", e)))?;

        Ok(plaintext)
    }
}

/// Bytes a segment adds to its plaintext: a 12-byte nonce before it and a
/// 16-byte tag after it.
pub const SEGMENT_OVERHEAD: usize = NONCE_LEN + 16;
/// Bytes a segment buffer reserves for the nonce before its plaintext.
pub const NONCE_LEN: usize = 12;

/// A data key (DEK): it encrypts segments, each with its own random nonce,
/// and is stored wrapped by the KEK (`wrapped`, for `decrypt_object`).
pub struct DataKey {
    cipher: Aes256Gcm,
    pub wrapped: String,
}

impl DataKey {
    /// Encrypts in place a segment buffer of NONCE_LEN reserved bytes and
    /// then the plaintext: it becomes [12-byte nonce][ciphertext][16-byte
    /// tag], what `decrypt_object` reads. `index` is the segment's number
    /// among the segments of this key, authenticated with it, so segments
    /// cannot be reordered without failing decryption.
    pub fn seal(&self, segment: &mut Vec<u8>, index: u64) -> Result<(), AuthError> {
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
                &index.to_be_bytes(),
                &mut segment[NONCE_LEN..],
            )
            .map_err(|e| AuthError::InternalError(format!("Data encryption failed: {}", e)))?;
        segment[..NONCE_LEN].copy_from_slice(&nonce);
        segment.extend_from_slice(&tag);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encrypt(mgr: &SseManager, plaintext: &[u8]) -> (Vec<u8>, String) {
        let key = mgr.data_key().unwrap();
        let mut segment = vec![0; NONCE_LEN];
        segment.extend_from_slice(plaintext);
        key.seal(&mut segment, 0).unwrap();
        assert_eq!(segment.len(), plaintext.len() + SEGMENT_OVERHEAD);
        (segment, key.wrapped)
    }

    #[test]
    fn test_encrypt_decrypt_roundtrip() {
        let kek = [42u8; 32];
        let mgr = SseManager::new(kek);
        let plaintext = b"hello world secret data";
        let (ciphertext, dek_b64) = encrypt(&mgr, plaintext);
        assert_ne!(ciphertext.as_slice(), plaintext.as_slice());
        let decrypted = mgr.decrypt_object(&ciphertext, &dek_b64, 0).unwrap();
        assert_eq!(decrypted, plaintext);
    }

    #[test]
    fn test_segments_of_one_key_decrypt_alone() {
        let mgr = SseManager::new([3u8; 32]);
        let key = mgr.data_key().unwrap();
        let seal = |plain: &[u8], index: u64| {
            let mut segment = vec![0; NONCE_LEN];
            segment.extend_from_slice(plain);
            key.seal(&mut segment, index).unwrap();
            segment
        };
        let (a, b) = (seal(b"same", 0), seal(b"same", 1));
        assert_ne!(
            a[..NONCE_LEN],
            b[..NONCE_LEN],
            "each segment has its own nonce"
        );
        assert_eq!(mgr.decrypt_object(&a, &key.wrapped, 0).unwrap(), b"same");
        assert_eq!(mgr.decrypt_object(&b, &key.wrapped, 1).unwrap(), b"same");
        let empty = seal(b"", 2);
        assert_eq!(mgr.decrypt_object(&empty, &key.wrapped, 2).unwrap(), b"");
        // Segments of one key cannot be swapped: each is bound to its index.
        assert!(mgr.decrypt_object(&a, &key.wrapped, 1).is_err());
        assert!(mgr.decrypt_object(&b, &key.wrapped, 0).is_err());
    }

    #[test]
    fn test_wrong_kek_fails() {
        let kek1 = [1u8; 32];
        let kek2 = [2u8; 32];
        let mgr1 = SseManager::new(kek1);
        let mgr2 = SseManager::new(kek2);
        let plaintext = b"secret";
        let (ciphertext, dek_b64) = encrypt(&mgr1, plaintext);
        assert!(mgr2.decrypt_object(&ciphertext, &dek_b64, 0).is_err());
    }

    #[test]
    fn test_tampered_ciphertext_rejected() {
        let kek = [7u8; 32];
        let mgr = SseManager::new(kek);
        let (mut ciphertext, dek_b64) = encrypt(&mgr, b"sensitive");
        ciphertext[13] ^= 0xff; // flip a byte in the ciphertext
        assert!(mgr.decrypt_object(&ciphertext, &dek_b64, 0).is_err());
    }

    #[test]
    fn test_tampered_dek_rejected() {
        let kek = [8u8; 32];
        let mgr = SseManager::new(kek);
        let (ciphertext, mut dek_b64) = encrypt(&mgr, b"sensitive");
        // flip a byte in the base64-decoded DEK blob
        let mut dek_bytes = base64::engine::general_purpose::STANDARD
            .decode(&dek_b64)
            .unwrap();
        dek_bytes[13] ^= 0xff;
        dek_b64 = base64::engine::general_purpose::STANDARD.encode(&dek_bytes);
        assert!(mgr.decrypt_object(&ciphertext, &dek_b64, 0).is_err());
    }

    #[test]
    fn test_truncated_inputs_rejected() {
        let kek = [9u8; 32];
        let mgr = SseManager::new(kek);
        let (ciphertext, dek_b64) = encrypt(&mgr, b"data");
        // Truncated ciphertext
        assert!(mgr.decrypt_object(&ciphertext[..5], &dek_b64, 0).is_err());
        // Truncated DEK blob
        let short_dek = base64::engine::general_purpose::STANDARD.encode([0u8; 5]);
        assert!(mgr.decrypt_object(&ciphertext, &short_dek, 0).is_err());
    }
}
