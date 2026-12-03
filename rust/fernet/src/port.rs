//! Fernet token decryption/encryption.
//!
//! Spec (the `cryptography` implementation Airflow uses):
//! `base64url(version || timestamp_be_u64 || iv[16] || ciphertext || hmac_sha256[32])`, where the
//! key is `base64url(32 bytes)`, the first 16 bytes sign and the last 16 encrypt, the HMAC covers
//! everything before it, and the ciphertext is AES-128-CBC with PKCS7 padding.
//!
//! MultiFernet: a comma-separated key list, the first key encrypts, every key may decrypt.

use aes::Aes128;
use base64::Engine;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use cbc::cipher::{BlockModeDecrypt, BlockModeEncrypt, KeyIvInit, block_padding::Pkcs7};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

/// Python's Fernet emits urlsafe base64 **with** padding and accepts either on the way in.
const B64: GeneralPurpose = GeneralPurpose::new(
    &base64::alphabet::URL_SAFE,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

type Encryptor = cbc::Encryptor<Aes128>;
type Decryptor = cbc::Decryptor<Aes128>;

const VERSION: u8 = 0x80;
const IV_LEN: usize = 16;
const HMAC_LEN: usize = 32;
const MIN_TOKEN: usize = 1 + 8 + IV_LEN + 16 + HMAC_LEN;

#[derive(Debug, PartialEq, Eq)]
pub enum DecryptError {
    BadKey(String),
    BadToken,
    InvalidSignature,
    UnsupportedVersion,
    Malformed,
}

fn decode_key(key: &str) -> Result<[u8; 32], DecryptError> {
    let raw = B64
        .decode(key.trim())
        .map_err(|err| DecryptError::BadKey(err.to_string()))?;
    raw.try_into()
        .map_err(|_| DecryptError::BadKey("key is not 32 bytes".into()))
}

fn b64(data: &[u8]) -> String {
    B64.encode(data)
}

/// Decrypts with the first key that verifies, like `MultiFernet`.
pub fn decrypt(token: &str, keys: &str) -> Result<Vec<u8>, DecryptError> {
    let raw = B64
        .decode(token.trim())
        .map_err(|_| DecryptError::BadToken)?;
    if raw.len() < MIN_TOKEN {
        return Err(DecryptError::Malformed);
    }
    let (signed, signature) = raw.split_at(raw.len() - HMAC_LEN);
    let mut last_error = DecryptError::InvalidSignature;
    for key in keys.split(',').filter(|key| !key.trim().is_empty()) {
        let key = decode_key(key)?;
        let (signing, encryption) = key.split_at(16);
        let encryption: &[u8; 16] = encryption
            .try_into()
            .map_err(|_| DecryptError::BadKey("key is not 32 bytes".into()))?;
        let mut mac = Hmac::<Sha256>::new_from_slice(signing)
            .map_err(|_| DecryptError::BadKey("hmac".into()))?;
        mac.update(signed);
        if mac.verify_slice(signature).is_err() {
            last_error = DecryptError::InvalidSignature;
            continue;
        }
        if signed[0] != VERSION {
            return Err(DecryptError::UnsupportedVersion);
        }
        // version || timestamp || iv || ciphertext
        let iv: &[u8; IV_LEN] = (&signed[9..9 + IV_LEN])
            .try_into()
            .map_err(|_| DecryptError::Malformed)?;
        let ciphertext = &signed[9 + IV_LEN..];
        let mut buffer = ciphertext.to_vec();
        let plaintext = Decryptor::new(encryption.into(), iv.into())
            .decrypt_padded::<Pkcs7>(&mut buffer)
            .map_err(|_| DecryptError::Malformed)?;
        return Ok(plaintext.to_vec());
    }
    Err(last_error)
}

/// Encrypts with a fresh IV and the current timestamp, like [`encrypt_new`]. Kept as the short name
/// callers already use; a deterministic IV would make equal plaintexts equal ciphertexts.
pub fn encrypt(plaintext: &[u8], keys: &str) -> Result<String, DecryptError> {
    encrypt_new(plaintext, keys)
}

/// Encrypts with a fresh IV from the OS CSPRNG and the current timestamp, as
/// `cryptography.fernet.Fernet.encrypt` does.
pub fn encrypt_new(plaintext: &[u8], keys: &str) -> Result<String, DecryptError> {
    let mut iv = [0u8; IV_LEN];
    getrandom::fill(&mut iv).map_err(|_| DecryptError::BadKey("rng".into()))?;
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| DecryptError::BadKey("clock".into()))?
        .as_secs();
    encrypt_with(plaintext, keys, iv, timestamp)
}

fn encrypt_with(
    plaintext: &[u8],
    keys: &str,
    iv: [u8; IV_LEN],
    timestamp: u64,
) -> Result<String, DecryptError> {
    let first = keys
        .split(',')
        .find(|key| !key.trim().is_empty())
        .ok_or_else(|| DecryptError::BadKey("no key".into()))?;
    let key = decode_key(first)?;
    let (signing, encryption) = key.split_at(16);
    let encryption: &[u8; 16] = encryption
        .try_into()
        .map_err(|_| DecryptError::BadKey("key is not 32 bytes".into()))?;

    let mut signed = Vec::with_capacity(9 + IV_LEN + plaintext.len() + 16);
    signed.push(VERSION);
    signed.extend_from_slice(&timestamp.to_be_bytes());
    signed.extend_from_slice(&iv);
    signed.extend_from_slice(
        &Encryptor::new(encryption.into(), (&iv).into()).encrypt_padded_vec::<Pkcs7>(plaintext),
    );

    let mut mac =
        Hmac::<Sha256>::new_from_slice(signing).map_err(|_| DecryptError::BadKey("hmac".into()))?;
    mac.update(&signed);
    signed.extend_from_slice(&mac.finalize().into_bytes());
    Ok(b64(&signed))
}

#[cfg(test)]
mod tests {
    use super::*;

    // Test-only vector produced by Python with a freshly generated key:
    //   Fernet(b"SNfD3U5_ZTRhomsZy1MCjGAMgzDd1O5nDwZO4pcVCeM=").encrypt(b"canary-secret-value")
    const KEY: &str = "SNfD3U5_ZTRhomsZy1MCjGAMgzDd1O5nDwZO4pcVCeM=";
    const TOKEN: &str = "gAAAAABrEZrS_SWCI8A6MERFq3wJdp0Hzy7JpVGd-l2U1O4hlgJXQcr1koWjyj79u12SGK7-rn7uDBD1-k6Q6I2BeKAIAm6Yp8mjNlwCqq1yoFXkeieAgOM=";

    #[test]
    fn decrypts_a_python_token() {
        assert_eq!(
            decrypt(TOKEN, KEY).expect("decrypts"),
            b"canary-secret-value"
        );
    }

    #[test]
    fn fresh_encryption_round_trips_and_differs() {
        let first = encrypt_new(b"canary-secret-value", KEY).expect("encrypts");
        let second = encrypt_new(b"canary-secret-value", KEY).expect("encrypts");
        assert_ne!(first, second, "the IV must be fresh");
        assert_eq!(
            decrypt(&first, KEY).expect("decrypts"),
            b"canary-secret-value"
        );
        assert_eq!(
            decrypt(&second, KEY).expect("decrypts"),
            b"canary-secret-value"
        );
    }

    #[test]
    fn round_trips() {
        let token = encrypt(b"hello", KEY).expect("encrypts");
        assert_eq!(decrypt(&token, KEY).expect("decrypts"), b"hello");
    }

    #[test]
    fn encrypt_never_reuses_the_iv() {
        let first = encrypt(b"same", KEY).expect("encrypts");
        let second = encrypt(b"same", KEY).expect("encrypts");
        assert_ne!(first, second);
    }

    #[test]
    fn reject_tampered_and_bad_version() {
        let token = encrypt(b"hello", KEY).expect("encrypts");
        let mut raw = B64.decode(&token).expect("decodes");
        let last = raw.len() - 1;
        raw[last] ^= 1;
        let tampered = b64(&raw);
        assert_eq!(decrypt(&tampered, KEY), Err(DecryptError::InvalidSignature));

        let mut raw = B64
            .decode(encrypt(b"hello", KEY).expect("encrypts"))
            .expect("decodes");
        raw[0] = 0x81;
        // Re-sign so the version check is what rejects it.
        let key = decode_key(KEY).expect("key");
        let mut mac = Hmac::<Sha256>::new_from_slice(&key[..16]).expect("mac");
        let body_len = raw.len() - HMAC_LEN;
        mac.update(&raw[..body_len]);
        let sig = mac.finalize().into_bytes();
        raw.truncate(body_len);
        raw.extend_from_slice(&sig);
        assert_eq!(
            decrypt(&b64(&raw), KEY),
            Err(DecryptError::UnsupportedVersion)
        );
    }

    #[test]
    fn multi_key_accepts_any_key() {
        let other = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
        let token = encrypt(b"multi", KEY).expect("encrypts");
        assert_eq!(
            decrypt(&token, &format!("{other},{KEY}")).expect("second key"),
            b"multi"
        );
    }
}
