//! Small, dependency-light security helpers: randomness, hashing, join codes.

use anyhow::{anyhow, bail, Result};
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use sha2::{Digest, Sha256};
use std::path::Path;

/// `nbytes` of OS-provided cryptographically secure randomness, as hex.
pub fn random_hex(nbytes: usize) -> String {
    let mut buf = vec![0u8; nbytes];
    getrandom::getrandom(&mut buf).expect("the OS random number generator is unavailable");
    buf.iter().map(|b| format!("{b:02x}")).collect()
}

/// SHA-256 of a string, as hex. Secrets are stored only in this form.
pub fn sha256_hex(s: &str) -> String {
    Sha256::digest(s.as_bytes()).iter().map(|b| format!("{b:02x}")).collect()
}

/// Constant-time string comparison (does not stop at the first differing byte).
pub fn ct_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b) {
        diff |= x ^ y;
    }
    diff == 0
}

/// SHA-256 of raw bytes, as hex (blob ids are this).
pub fn sha256_bytes_hex(data: &[u8]) -> String {
    Sha256::digest(data).iter().map(|b| format!("{b:02x}")).collect()
}

/// A blob id is exactly 64 lowercase hex characters. Checked everywhere an id is used
/// to build a file path, so a hostile id can never escape the blob folder.
pub fn is_blob_id(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub fn pem_to_der(pem: &str) -> Result<Vec<u8>> {
    let body: String =
        pem.lines().map(str::trim).filter(|l| !l.starts_with("-----")).collect();
    STANDARD.decode(body.as_bytes()).map_err(|e| anyhow!("bad PEM data: {e}"))
}

pub fn der_to_pem(der: &[u8]) -> String {
    let b64 = STANDARD.encode(der);
    let mut s = String::from("-----BEGIN CERTIFICATE-----\n");
    for chunk in b64.as_bytes().chunks(64) {
        s.push_str(std::str::from_utf8(chunk).expect("base64 is ASCII"));
        s.push('\n');
    }
    s.push_str("-----END CERTIFICATE-----\n");
    s
}

const CODE_PREFIX: &str = "SYM1";

/// A join code bundles the cluster CA certificate (so the worker can verify the
/// coordinator) with a short-lived join token:  SYM1.<ca>.<token>
pub fn encode_join_code(ca_pem: &str, token: &str) -> Result<String> {
    Ok(format!("{CODE_PREFIX}.{}.{token}", URL_SAFE_NO_PAD.encode(pem_to_der(ca_pem)?)))
}

/// Returns (ca_pem, join_token).
pub fn decode_join_code(code: &str) -> Result<(String, String)> {
    let parts: Vec<&str> = code.trim().split('.').collect();
    if parts.len() != 3 || parts[0] != CODE_PREFIX {
        bail!("that is not a Symbion join code (expected SYM1.<ca>.<token>)");
    }
    let der = URL_SAFE_NO_PAD
        .decode(parts[1])
        .map_err(|e| anyhow!("the join code is damaged (copy it again, all on one line): {e}"))?;
    Ok((der_to_pem(&der), parts[2].to_string()))
}

/// Write a file that only the current user should read (0600 on Unix).
pub fn write_secret(path: &Path, content: &str) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)?;
        f.write_all(content.as_bytes())
    }
    #[cfg(not(unix))]
    {
        std::fs::write(path, content)
    }
}

/// "outer: inner: root cause" for an error and all its sources. tonic's own message
/// is just "transport error", which hides the useful part (TLS, refused, timeout...).
pub fn error_chain(e: &(dyn std::error::Error + 'static)) -> String {
    let mut s = e.to_string();
    let mut cur = e.source();
    while let Some(c) = cur {
        let t = c.to_string();
        if !s.ends_with(&t) {
            s.push_str(": ");
            s.push_str(&t);
        }
        cur = c.source();
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn join_code_roundtrip() {
        let der = vec![1u8, 2, 3, 250, 251, 252, 0, 9];
        let pem = der_to_pem(&der);
        let code = encode_join_code(&pem, "abc123").unwrap();
        let (pem2, tok) = decode_join_code(&code).unwrap();
        assert_eq!(tok, "abc123");
        assert_eq!(pem_to_der(&pem2).unwrap(), der);
    }

    #[test]
    fn bad_codes_rejected() {
        assert!(decode_join_code("nonsense").is_err());
        assert!(decode_join_code("SYM1.!!!.tok").is_err());
    }

    #[test]
    fn ct_eq_works() {
        assert!(ct_eq("abc", "abc"));
        assert!(!ct_eq("abc", "abd"));
        assert!(!ct_eq("abc", "abcd"));
    }

    #[test]
    fn random_is_random_and_hashes_are_stable() {
        assert_ne!(random_hex(16), random_hex(16));
        assert_eq!(random_hex(16).len(), 32);
        assert_eq!(
            sha256_hex("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
}
