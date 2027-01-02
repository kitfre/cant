//! Post-quantum hybrid identity (`Ed25519 + ML-DSA-65`), domain-separated handshake transcripts,
//! key-rotation proofs, and single-use `cant-join-v1:` enrollment tokens.

use aws_lc_rs::{
    constant_time,
    rand::{SecureRandom, SystemRandom},
    signature::{
        Ed25519KeyPair, KeyPair, PqdsaKeyPair, UnparsedPublicKey, ED25519, ML_DSA_65,
        ML_DSA_65_SIGNING,
    },
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use cant_protocol::daemon::{HubId, NodeId};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::Path;

/// Wire identifier for the hybrid authentication algorithm.
pub const AUTH_ALGORITHM: &str = "ed25519+ml-dsa-65-v1";

/// Copy-pasteable enrollment token prefix.
pub const JOIN_TOKEN_PREFIX: &str = "cant-join-v1:";

/// Domain separation labels for handshake and management transcripts.
pub const DOMAIN_HUB_CHALLENGE: &[u8] = b"cant-node-v1-hub";
pub const DOMAIN_NODE_AUTH: &[u8] = b"cant-node-v1-node";
pub const DOMAIN_ENROLL: &[u8] = b"cant-node-v1-enroll";
pub const DOMAIN_ROTATE: &[u8] = b"cant-node-v1-rotate";

pub const ED25519_PUBLIC_KEY_LEN: usize = 32;
pub const ED25519_SIGNATURE_LEN: usize = 64;
pub const ENROLLMENT_SECRET_LEN: usize = 32;
pub const NONCE_LEN: usize = 32;
pub const MAX_JOIN_TOKEN_BYTES: usize = 8192;
pub const MAX_JOIN_URL_BYTES: usize = 512;

#[derive(Debug, thiserror::Error)]
pub enum CryptoError {
    #[error("cryptographic operation failed: {0}")]
    Crypto(&'static str),
    #[error("invalid key material: {0}")]
    InvalidKey(String),
    #[error("invalid signature: {0}")]
    InvalidSignature(&'static str),
    #[error("invalid enrollment token: {0}")]
    InvalidToken(String),
    #[error("identity persistence I/O failed ({context}): {source}")]
    Io {
        context: &'static str,
        #[source]
        source: std::io::Error,
    },
}

/// Public half of a hybrid `Ed25519 + ML-DSA-65` identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HybridPublicKey {
    pub ed25519_pk: Vec<u8>,
    pub mldsa65_pk: Vec<u8>,
}

impl HybridPublicKey {
    pub fn validate(&self) -> Result<(), CryptoError> {
        if self.ed25519_pk.len() != ED25519_PUBLIC_KEY_LEN {
            return Err(CryptoError::InvalidKey(format!(
                "expected {ED25519_PUBLIC_KEY_LEN}-byte Ed25519 public key, got {}",
                self.ed25519_pk.len()
            )));
        }
        let expected_pq = ML_DSA_65_SIGNING.public_key_len();
        if self.mldsa65_pk.len() != expected_pq {
            return Err(CryptoError::InvalidKey(format!(
                "expected {expected_pq}-byte ML-DSA-65 public key, got {}",
                self.mldsa65_pk.len()
            )));
        }
        Ok(())
    }

    fn fingerprint_hex_16(&self) -> String {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&self.ed25519_pk);
        hasher.update(&self.mldsa65_pk);
        let hex = hasher.finalize().to_hex();
        hex[..16].to_owned()
    }

    /// Derive canonical `node_<16 hex>` identifier from `blake3(ed25519_pk || mldsa65_pk)`.
    pub fn node_id(&self) -> NodeId {
        NodeId(format!("node_{}", self.fingerprint_hex_16()))
    }

    /// Derive canonical `hub_<16 hex>` identifier from `blake3(ed25519_pk || mldsa65_pk)`.
    pub fn hub_id(&self) -> HubId {
        HubId(format!("hub_{}", self.fingerprint_hex_16()))
    }
}

/// Dual signature requiring both `Ed25519` and `ML-DSA-65` to verify.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HybridSignature {
    pub ed25519_sig: Vec<u8>,
    pub mldsa65_sig: Vec<u8>,
}

/// Dual-signed key rotation proof signed by BOTH the old and new hybrid keypairs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyRotationProof {
    pub old_sig: HybridSignature,
    pub new_sig: HybridSignature,
}

/// Zeroizing container for PKCS#8 secret bytes.
struct SecretBytes(Vec<u8>);

impl Drop for SecretBytes {
    fn drop(&mut self) {
        for b in &mut self.0 {
            // SAFETY: volatile write prevents dead-store elimination of key bytes on drop.
            unsafe {
                std::ptr::write_volatile(b, 0);
            }
        }
    }
}

/// Hybrid `Ed25519 + ML-DSA-65` signing keypair. Secret material is never exposed in `Debug`.
pub struct HybridKeypair {
    ed25519: Ed25519KeyPair,
    mldsa65: PqdsaKeyPair,
    ed25519_pkcs8: SecretBytes,
    mldsa65_pkcs8: SecretBytes,
    public: HybridPublicKey,
}

impl fmt::Debug for HybridKeypair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HybridKeypair")
            .field("alg", &AUTH_ALGORITHM)
            .field("node_id", &self.node_id())
            .field("secret", &"[redacted]")
            .finish()
    }
}

#[derive(Serialize, Deserialize)]
struct PersistedIdentityFile {
    version: u32,
    alg: String,
    ed25519_pkcs8: String,
    mldsa65_pkcs8: String,
}

impl HybridKeypair {
    /// Generate a fresh FIPS-lineage hybrid keypair (`Ed25519` + `ML-DSA-65`).
    pub fn generate() -> Result<Self, CryptoError> {
        let rng = SystemRandom::new();
        let ed_doc = Ed25519KeyPair::generate_pkcs8(&rng)
            .map_err(|_| CryptoError::Crypto("Ed25519 key generation failed"))?;
        let mldsa = PqdsaKeyPair::generate(&ML_DSA_65_SIGNING)
            .map_err(|_| CryptoError::Crypto("ML-DSA-65 key generation failed"))?;
        let mldsa_doc = mldsa
            .to_pkcs8v1()
            .map_err(|_| CryptoError::Crypto("ML-DSA-65 PKCS#8 export failed"))?;
        Self::from_pkcs8(ed_doc.as_ref(), mldsa_doc.as_ref())
    }

    /// Reconstruct a hybrid keypair from PKCS#8 v1 DER encodings.
    pub fn from_pkcs8(ed25519_pkcs8: &[u8], mldsa65_pkcs8: &[u8]) -> Result<Self, CryptoError> {
        let ed25519 = Ed25519KeyPair::from_pkcs8(ed25519_pkcs8)
            .map_err(|e| CryptoError::InvalidKey(format!("invalid Ed25519 PKCS#8: {e}")))?;
        let mldsa65 = PqdsaKeyPair::from_pkcs8(&ML_DSA_65_SIGNING, mldsa65_pkcs8)
            .map_err(|e| CryptoError::InvalidKey(format!("invalid ML-DSA-65 PKCS#8: {e}")))?;
        let public = HybridPublicKey {
            ed25519_pk: ed25519.public_key().as_ref().to_vec(),
            mldsa65_pk: mldsa65.public_key().as_ref().to_vec(),
        };
        public.validate()?;
        Ok(Self {
            ed25519,
            mldsa65,
            ed25519_pkcs8: SecretBytes(ed25519_pkcs8.to_vec()),
            mldsa65_pkcs8: SecretBytes(mldsa65_pkcs8.to_vec()),
            public,
        })
    }

    pub fn public_key(&self) -> &HybridPublicKey {
        &self.public
    }

    pub fn node_id(&self) -> NodeId {
        self.public.node_id()
    }

    pub fn hub_id(&self) -> HubId {
        self.public.hub_id()
    }

    /// Sign an arbitrary domain-separated transcript with BOTH `Ed25519` and `ML-DSA-65`.
    pub fn sign(&self, transcript: &[u8]) -> Result<HybridSignature, CryptoError> {
        let ed_sig = self.ed25519.sign(transcript);
        let mut pq_sig = vec![0u8; ML_DSA_65_SIGNING.signature_len()];
        let pq_len = self
            .mldsa65
            .sign(transcript, &mut pq_sig)
            .map_err(|_| CryptoError::Crypto("ML-DSA-65 signing failed"))?;
        pq_sig.truncate(pq_len);
        Ok(HybridSignature {
            ed25519_sig: ed_sig.as_ref().to_vec(),
            mldsa65_sig: pq_sig,
        })
    }

    /// Persist this identity atomically (`0600` temp file + `fsync` + `rename` + dir `fsync`).
    pub fn save_to_path(&self, path: &Path) -> Result<(), CryptoError> {
        let payload = PersistedIdentityFile {
            version: 1,
            alg: AUTH_ALGORITHM.to_owned(),
            ed25519_pkcs8: URL_SAFE_NO_PAD.encode(&self.ed25519_pkcs8.0),
            mldsa65_pkcs8: URL_SAFE_NO_PAD.encode(&self.mldsa65_pkcs8.0),
        };
        let bytes = serde_json::to_vec_pretty(&payload)
            .map_err(|_| CryptoError::Crypto("failed to serialize identity file"))?;
        write_atomic_file(path, &bytes, 0o600)
    }

    /// Load a persisted hybrid identity without following symlinks on Unix.
    pub fn load_from_path(path: &Path) -> Result<Self, CryptoError> {
        let raw = read_regular_file(path, 64 * 1024)?;
        let parsed: PersistedIdentityFile = serde_json::from_slice(&raw)
            .map_err(|e| CryptoError::InvalidKey(format!("corrupt identity JSON: {e}")))?;
        if parsed.version != 1 || parsed.alg != AUTH_ALGORITHM {
            return Err(CryptoError::InvalidKey(format!(
                "unsupported identity version={} alg={}",
                parsed.version, parsed.alg
            )));
        }
        let ed = URL_SAFE_NO_PAD
            .decode(parsed.ed25519_pkcs8.as_bytes())
            .map_err(|e| CryptoError::InvalidKey(format!("invalid Ed25519 base64: {e}")))?;
        let pq = URL_SAFE_NO_PAD
            .decode(parsed.mldsa65_pkcs8.as_bytes())
            .map_err(|e| CryptoError::InvalidKey(format!("invalid ML-DSA-65 base64: {e}")))?;
        Self::from_pkcs8(&ed, &pq)
    }

    /// Load an existing identity or atomically generate and persist a new one.
    pub fn load_or_generate(path: &Path) -> Result<Self, CryptoError> {
        match fs::symlink_metadata(path) {
            Ok(_) => Self::load_from_path(path),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let kp = Self::generate()?;
                kp.save_to_path(path)?;
                Ok(kp)
            }
            Err(source) => Err(CryptoError::Io {
                context: "stat identity file",
                source,
            }),
        }
    }
}

/// Verify a hybrid signature against `pk` over `transcript`.
///
/// Fails closed unless **BOTH** `Ed25519` AND `ML-DSA-65` signatures are valid.
pub fn verify_hybrid(
    pk: &HybridPublicKey,
    transcript: &[u8],
    sig: &HybridSignature,
) -> Result<(), CryptoError> {
    pk.validate()?;
    if sig.ed25519_sig.len() != ED25519_SIGNATURE_LEN {
        return Err(CryptoError::InvalidSignature(
            "invalid Ed25519 signature length",
        ));
    }
    if sig.mldsa65_sig.len() != ML_DSA_65_SIGNING.signature_len() {
        return Err(CryptoError::InvalidSignature(
            "invalid ML-DSA-65 signature length",
        ));
    }
    UnparsedPublicKey::new(&ED25519, &pk.ed25519_pk)
        .verify(transcript, &sig.ed25519_sig)
        .map_err(|_| CryptoError::InvalidSignature("Ed25519 verification failed"))?;
    UnparsedPublicKey::new(&ML_DSA_65, &pk.mldsa65_pk)
        .verify(transcript, &sig.mldsa65_sig)
        .map_err(|_| CryptoError::InvalidSignature("ML-DSA-65 verification failed"))?;
    Ok(())
}

/// Produce a key-rotation proof signed by BOTH old and new hybrid keypairs.
pub fn sign_rotation(
    old_kp: &HybridKeypair,
    new_kp: &HybridKeypair,
    transcript: &[u8],
) -> Result<KeyRotationProof, CryptoError> {
    Ok(KeyRotationProof {
        old_sig: old_kp.sign(transcript)?,
        new_sig: new_kp.sign(transcript)?,
    })
}

/// Verify a key-rotation proof; requires ALL FOUR signatures (old+new x Ed25519+ML-DSA-65).
pub fn verify_rotation(
    old_pk: &HybridPublicKey,
    new_pk: &HybridPublicKey,
    transcript: &[u8],
    proof: &KeyRotationProof,
) -> Result<(), CryptoError> {
    verify_hybrid(old_pk, transcript, &proof.old_sig)?;
    verify_hybrid(new_pk, transcript, &proof.new_sig)?;
    Ok(())
}

fn push_field(buf: &mut Vec<u8>, bytes: &[u8]) {
    let len = u32::try_from(bytes.len()).expect("transcript field fits in u32");
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(bytes);
}

fn build_handshake_transcript(
    domain: &[u8],
    hub_id: &HubId,
    node_id: &NodeId,
    hub_tls_sha256: &[u8; 32],
    client_nonce: &[u8; NONCE_LEN],
    hub_nonce: &[u8; NONCE_LEN],
    conn_id: &str,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(256);
    push_field(&mut out, domain);
    push_field(&mut out, hub_id.as_str().as_bytes());
    push_field(&mut out, node_id.as_str().as_bytes());
    push_field(&mut out, hub_tls_sha256);
    push_field(&mut out, client_nonce);
    push_field(&mut out, hub_nonce);
    push_field(&mut out, conn_id.as_bytes());
    out
}

/// Domain-separated transcript signed by Hub in `Challenge` (`"cant-node-v1-hub"`).
pub fn transcript_hub_challenge(
    hub_id: &HubId,
    node_id: &NodeId,
    hub_tls_sha256: &[u8; 32],
    client_nonce: &[u8; NONCE_LEN],
    hub_nonce: &[u8; NONCE_LEN],
    conn_id: &str,
) -> Vec<u8> {
    build_handshake_transcript(
        DOMAIN_HUB_CHALLENGE,
        hub_id,
        node_id,
        hub_tls_sha256,
        client_nonce,
        hub_nonce,
        conn_id,
    )
}

/// Domain-separated transcript signed by Node in `Authenticate` (`"cant-node-v1-node"`).
pub fn transcript_node_auth(
    hub_id: &HubId,
    node_id: &NodeId,
    hub_tls_sha256: &[u8; 32],
    client_nonce: &[u8; NONCE_LEN],
    hub_nonce: &[u8; NONCE_LEN],
    conn_id: &str,
) -> Vec<u8> {
    build_handshake_transcript(
        DOMAIN_NODE_AUTH,
        hub_id,
        node_id,
        hub_tls_sha256,
        client_nonce,
        hub_nonce,
        conn_id,
    )
}

/// Domain-separated transcript signed by Node during initial enrollment (`"cant-node-v1-enroll"`).
pub fn transcript_enroll(
    hub_id: &HubId,
    hub_tls_sha256: &[u8; 32],
    token_hash: &[u8; 32],
    node_name: &str,
    node_pk: &HybridPublicKey,
    client_nonce: &[u8; NONCE_LEN],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(2200);
    push_field(&mut out, DOMAIN_ENROLL);
    push_field(&mut out, hub_id.as_str().as_bytes());
    push_field(&mut out, hub_tls_sha256);
    push_field(&mut out, token_hash);
    push_field(&mut out, node_name.as_bytes());
    push_field(&mut out, &node_pk.ed25519_pk);
    push_field(&mut out, &node_pk.mldsa65_pk);
    push_field(&mut out, client_nonce);
    out
}

/// Domain-separated transcript signed by BOTH old & new keypairs during key rotation (`"cant-node-v1-rotate"`).
pub fn transcript_rotate(
    hub_id: &HubId,
    node_id: &NodeId,
    hub_tls_sha256: &[u8; 32],
    next_key_version: u64,
    old_pk: &HybridPublicKey,
    new_pk: &HybridPublicKey,
    challenge_nonce: &[u8; NONCE_LEN],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(4300);
    push_field(&mut out, DOMAIN_ROTATE);
    push_field(&mut out, hub_id.as_str().as_bytes());
    push_field(&mut out, node_id.as_str().as_bytes());
    push_field(&mut out, hub_tls_sha256);
    push_field(&mut out, &next_key_version.to_be_bytes());
    push_field(&mut out, &old_pk.ed25519_pk);
    push_field(&mut out, &old_pk.mldsa65_pk);
    push_field(&mut out, &new_pk.ed25519_pk);
    push_field(&mut out, &new_pk.mldsa65_pk);
    push_field(&mut out, challenge_nonce);
    out
}

/// Generate `32` cryptographically secure random bytes (for nonces or enrollment secrets).
pub fn random_bytes_32() -> Result<[u8; 32], CryptoError> {
    let mut out = [0u8; 32];
    SystemRandom::new()
        .fill(&mut out)
        .map_err(|_| CryptoError::Crypto("CSPRNG failure"))?;
    Ok(out)
}

/// Hash a 32-byte enrollment secret with BLAKE3 for storage in Hub SQLite.
pub fn hash_enrollment_secret(secret: &[u8]) -> [u8; 32] {
    *blake3::hash(secret).as_bytes()
}

/// Constant-time comparison between `blake3(secret)` and a stored `expected_hash`.
pub fn verify_enrollment_secret_hash(secret: &[u8], expected_hash: &[u8; 32]) -> bool {
    let actual = hash_enrollment_secret(secret);
    constant_time::verify_slices_are_equal(&actual, expected_hash).is_ok()
}

/// Format 32 bytes as lowercase 64-char hex.
pub fn encode_hex_32(bytes: &[u8; 32]) -> String {
    let mut out = String::with_capacity(64);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// Parse a 64-char hex digest into `[u8; 32]`.
pub fn decode_hex_32(raw: &str) -> Result<[u8; 32], CryptoError> {
    if raw.len() != 64 || !raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(CryptoError::InvalidToken(
            "expected 64-character hex digest".into(),
        ));
    }
    let mut out = [0u8; 32];
    for (i, chunk) in raw.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        let s = std::str::from_utf8(chunk)
            .map_err(|_| CryptoError::InvalidToken("non-ASCII hex digest".into()))?;
        out[i] = u8::from_str_radix(s, 16)
            .map_err(|_| CryptoError::InvalidToken("invalid hex digest".into()))?;
    }
    Ok(out)
}

/// Single-line `cant-join-v1:<base64url(json)>` enrollment token payload.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinToken {
    pub url: String,
    pub hub_id: HubId,
    /// Lowercase 64-char hex SHA-256 of the Hub leaf TLS certificate DER.
    pub hub_tls_sha256: String,
    /// Base64url (no-pad) 32-byte Ed25519 public key of Hub.
    pub hub_ed25519_pk: String,
    /// Base64url (no-pad) ML-DSA-65 public key of Hub.
    pub hub_mldsa65_pk: String,
    /// Base64url (no-pad) 32-byte one-time enrollment secret.
    pub secret: String,
}

impl fmt::Debug for JoinToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinToken")
            .field("url", &self.url)
            .field("hub_id", &self.hub_id)
            .field("hub_tls_sha256", &self.hub_tls_sha256)
            .field("secret", &"[redacted]")
            .finish()
    }
}

impl JoinToken {
    pub fn from_parts(
        url: impl Into<String>,
        hub_pk: &HybridPublicKey,
        hub_tls_sha256: &[u8; 32],
        secret: &[u8; ENROLLMENT_SECRET_LEN],
    ) -> Result<Self, CryptoError> {
        hub_pk.validate()?;
        let token = Self {
            url: url.into(),
            hub_id: hub_pk.hub_id(),
            hub_tls_sha256: encode_hex_32(hub_tls_sha256),
            hub_ed25519_pk: URL_SAFE_NO_PAD.encode(&hub_pk.ed25519_pk),
            hub_mldsa65_pk: URL_SAFE_NO_PAD.encode(&hub_pk.mldsa65_pk),
            secret: URL_SAFE_NO_PAD.encode(secret),
        };
        token.validate()?;
        Ok(token)
    }

    pub fn validate(&self) -> Result<(), CryptoError> {
        if self.url.len() > MAX_JOIN_URL_BYTES {
            return Err(CryptoError::InvalidToken(format!(
                "hub url exceeds maximum length ({MAX_JOIN_URL_BYTES} bytes)"
            )));
        }
        let parsed = url::Url::parse(&self.url)
            .map_err(|e| CryptoError::InvalidToken(format!("invalid hub url: {e}")))?;
        if !matches!(parsed.scheme(), "wss" | "https") {
            return Err(CryptoError::InvalidToken(
                "hub url scheme must be wss or https".into(),
            ));
        }
        if parsed.host_str().is_none() {
            return Err(CryptoError::InvalidToken("hub url missing host".into()));
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(CryptoError::InvalidToken(
                "hub url must not contain userinfo".into(),
            ));
        }
        if parsed.query().is_some() || parsed.fragment().is_some() {
            return Err(CryptoError::InvalidToken(
                "hub url must not contain query parameters or fragments".into(),
            ));
        }
        let _ = self.hub_tls_sha256_bytes()?;
        let pk = self.hub_public_key()?;
        if pk.hub_id() != self.hub_id {
            return Err(CryptoError::InvalidToken(
                "hub_id does not match hub public key fingerprint".into(),
            ));
        }
        let _ = self.secret_bytes()?;
        Ok(())
    }

    pub fn hub_tls_sha256_bytes(&self) -> Result<[u8; 32], CryptoError> {
        decode_hex_32(&self.hub_tls_sha256)
    }

    pub fn hub_public_key(&self) -> Result<HybridPublicKey, CryptoError> {
        let ed = URL_SAFE_NO_PAD
            .decode(self.hub_ed25519_pk.as_bytes())
            .map_err(|e| CryptoError::InvalidToken(format!("invalid hub_ed25519_pk: {e}")))?;
        let pq = URL_SAFE_NO_PAD
            .decode(self.hub_mldsa65_pk.as_bytes())
            .map_err(|e| CryptoError::InvalidToken(format!("invalid hub_mldsa65_pk: {e}")))?;
        let pk = HybridPublicKey {
            ed25519_pk: ed,
            mldsa65_pk: pq,
        };
        pk.validate()
            .map_err(|e| CryptoError::InvalidToken(e.to_string()))?;
        Ok(pk)
    }

    pub fn secret_bytes(&self) -> Result<[u8; ENROLLMENT_SECRET_LEN], CryptoError> {
        let raw = URL_SAFE_NO_PAD
            .decode(self.secret.as_bytes())
            .map_err(|e| CryptoError::InvalidToken(format!("invalid secret base64: {e}")))?;
        raw.try_into().map_err(|_| {
            CryptoError::InvalidToken(format!("expected {ENROLLMENT_SECRET_LEN}-byte secret"))
        })
    }

    /// Encode as single-line `cant-join-v1:<base64url(json)>`.
    pub fn encode(&self) -> Result<String, CryptoError> {
        self.validate()?;
        let json = serde_json::to_vec(self)
            .map_err(|e| CryptoError::InvalidToken(format!("serialize failed: {e}")))?;
        Ok(format!(
            "{JOIN_TOKEN_PREFIX}{}",
            URL_SAFE_NO_PAD.encode(json)
        ))
    }

    /// Decode and validate `cant-join-v1:<base64url(json)>`.
    pub fn decode(raw: &str) -> Result<Self, CryptoError> {
        let trimmed = raw.trim();
        if trimmed.len() > MAX_JOIN_TOKEN_BYTES {
            return Err(CryptoError::InvalidToken(format!(
                "enrollment token exceeds maximum length ({MAX_JOIN_TOKEN_BYTES} bytes)"
            )));
        }
        let encoded = trimmed.strip_prefix(JOIN_TOKEN_PREFIX).ok_or_else(|| {
            CryptoError::InvalidToken(format!("missing {JOIN_TOKEN_PREFIX} prefix"))
        })?;
        let bytes = URL_SAFE_NO_PAD
            .decode(encoded.as_bytes())
            .map_err(|e| CryptoError::InvalidToken(format!("invalid base64url payload: {e}")))?;
        let token: Self = serde_json::from_slice(&bytes)
            .map_err(|e| CryptoError::InvalidToken(format!("invalid token JSON: {e}")))?;
        token.validate()?;
        Ok(token)
    }
}

pub(crate) fn write_atomic_file(path: &Path, bytes: &[u8], mode: u32) -> Result<(), CryptoError> {
    let parent = path.parent().ok_or_else(|| CryptoError::Io {
        context: "resolve parent directory",
        source: std::io::Error::new(std::io::ErrorKind::InvalidInput, "path has no parent"),
    })?;
    let created_parent = match fs::symlink_metadata(parent) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(CryptoError::InvalidKey(
                    "parent path must be a real directory, not a symlink".into(),
                ));
            }
            false
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            fs::create_dir_all(parent).map_err(|source| CryptoError::Io {
                context: "create parent directory",
                source,
            })?;
            let meta = fs::symlink_metadata(parent).map_err(|source| CryptoError::Io {
                context: "stat created parent directory",
                source,
            })?;
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(CryptoError::InvalidKey(
                    "parent path must be a real directory, not a symlink".into(),
                ));
            }
            true
        }
        Err(source) => {
            return Err(CryptoError::Io {
                context: "stat parent directory",
                source,
            })
        }
    };
    #[cfg(unix)]
    if created_parent {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
    }

    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let file_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("identity");
    let tmp = parent.join(format!(".{file_name}.tmp.{suffix}"));

    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(mode);
    }
    let mut file = opts.open(&tmp).map_err(|source| CryptoError::Io {
        context: "create temp file",
        source,
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Err(source) = file.set_permissions(fs::Permissions::from_mode(mode)) {
            drop(file);
            let _ = fs::remove_file(&tmp);
            return Err(CryptoError::Io {
                context: "fchmod temp file",
                source,
            });
        }
    }
    if let Err(source) = file.write_all(bytes).and_then(|()| file.sync_all()) {
        drop(file);
        let _ = fs::remove_file(&tmp);
        return Err(CryptoError::Io {
            context: "write and fsync temp file",
            source,
        });
    }
    drop(file);

    if let Err(source) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(CryptoError::Io {
            context: "rename temp file into place",
            source,
        });
    }

    if let Ok(dir) = File::open(parent) {
        let _ = dir.sync_all();
    }
    Ok(())
}

pub(crate) fn read_regular_file(path: &Path, max_bytes: u64) -> Result<Vec<u8>, CryptoError> {
    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = opts.open(path).map_err(|source| CryptoError::Io {
        context: "open secret/cert file",
        source,
    })?;
    let meta = file.metadata().map_err(|source| CryptoError::Io {
        context: "stat secret/cert file",
        source,
    })?;
    if !meta.is_file() {
        return Err(CryptoError::InvalidKey("expected a regular file".into()));
    }
    let mut buf = Vec::new();
    file.take(max_bytes + 1)
        .read_to_end(&mut buf)
        .map_err(|source| CryptoError::Io {
            context: "read secret/cert file",
            source,
        })?;
    if buf.len() as u64 > max_bytes {
        return Err(CryptoError::InvalidKey(format!(
            "file exceeds maximum size ({max_bytes} bytes)"
        )));
    }
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hybrid_sign_verify_and_bitflip_fail_closed() {
        let hub = HybridKeypair::generate().unwrap();
        let node = HybridKeypair::generate().unwrap();
        let tls_fp = [0x42u8; 32];
        let client_nonce = [0x11u8; 32];
        let hub_nonce = [0x22u8; 32];
        let conn_id = "conn-1";

        let t_hub = transcript_hub_challenge(
            &hub.hub_id(),
            &node.node_id(),
            &tls_fp,
            &client_nonce,
            &hub_nonce,
            conn_id,
        );
        let sig = hub.sign(&t_hub).unwrap();
        verify_hybrid(hub.public_key(), &t_hub, &sig).unwrap();

        // Cross-domain replay (hub transcript vs node transcript) MUST fail.
        let t_node = transcript_node_auth(
            &hub.hub_id(),
            &node.node_id(),
            &tls_fp,
            &client_nonce,
            &hub_nonce,
            conn_id,
        );
        assert!(verify_hybrid(hub.public_key(), &t_node, &sig).is_err());

        // Flip 1 bit in Ed25519 signature -> fails closed even with valid ML-DSA-65 sig.
        let mut bad_ed = sig.clone();
        bad_ed.ed25519_sig[0] ^= 0x01;
        assert!(verify_hybrid(hub.public_key(), &t_hub, &bad_ed).is_err());

        // Flip 1 bit in ML-DSA-65 signature -> fails closed even with valid Ed25519 sig.
        let mut bad_pq = sig.clone();
        bad_pq.mldsa65_sig[0] ^= 0x01;
        assert!(verify_hybrid(hub.public_key(), &t_hub, &bad_pq).is_err());

        // Flip 1 bit in hub_tls_sha256 -> fails closed.
        let mut bad_fp = tls_fp;
        bad_fp[31] ^= 0x80;
        let t_bad_fp = transcript_hub_challenge(
            &hub.hub_id(),
            &node.node_id(),
            &bad_fp,
            &client_nonce,
            &hub_nonce,
            conn_id,
        );
        assert!(verify_hybrid(hub.public_key(), &t_bad_fp, &sig).is_err());

        // Flip 1 bit in client_nonce, hub_nonce, or conn_id -> fails closed.
        let mut bad_cn = client_nonce;
        bad_cn[0] ^= 0x04;
        assert!(verify_hybrid(
            hub.public_key(),
            &transcript_hub_challenge(
                &hub.hub_id(),
                &node.node_id(),
                &tls_fp,
                &bad_cn,
                &hub_nonce,
                conn_id
            ),
            &sig
        )
        .is_err());

        let mut bad_hn = hub_nonce;
        bad_hn[15] ^= 0x10;
        assert!(verify_hybrid(
            hub.public_key(),
            &transcript_hub_challenge(
                &hub.hub_id(),
                &node.node_id(),
                &tls_fp,
                &client_nonce,
                &bad_hn,
                conn_id
            ),
            &sig
        )
        .is_err());

        assert!(verify_hybrid(
            hub.public_key(),
            &transcript_hub_challenge(
                &hub.hub_id(),
                &node.node_id(),
                &tls_fp,
                &client_nonce,
                &hub_nonce,
                "conn-2"
            ),
            &sig
        )
        .is_err());
    }

    #[test]
    fn key_rotation_requires_both_old_and_new_hybrid_keypairs() {
        let hub = HybridKeypair::generate().unwrap();
        let old_node = HybridKeypair::generate().unwrap();
        let new_node = HybridKeypair::generate().unwrap();
        let tls_fp = [0x99u8; 32];
        let nonce = [0x55u8; 32];

        let t = transcript_rotate(
            &hub.hub_id(),
            &old_node.node_id(),
            &tls_fp,
            2,
            old_node.public_key(),
            new_node.public_key(),
            &nonce,
        );
        let proof = sign_rotation(&old_node, &new_node, &t).unwrap();
        verify_rotation(old_node.public_key(), new_node.public_key(), &t, &proof).unwrap();

        // Tamper old Ed25519
        let mut p1 = proof.clone();
        p1.old_sig.ed25519_sig[3] ^= 1;
        assert!(verify_rotation(old_node.public_key(), new_node.public_key(), &t, &p1).is_err());

        // Tamper old ML-DSA-65
        let mut p2 = proof.clone();
        p2.old_sig.mldsa65_sig[7] ^= 1;
        assert!(verify_rotation(old_node.public_key(), new_node.public_key(), &t, &p2).is_err());

        // Tamper new Ed25519
        let mut p3 = proof.clone();
        p3.new_sig.ed25519_sig[5] ^= 1;
        assert!(verify_rotation(old_node.public_key(), new_node.public_key(), &t, &p3).is_err());

        // Tamper new ML-DSA-65
        let mut p4 = proof.clone();
        p4.new_sig.mldsa65_sig[11] ^= 1;
        assert!(verify_rotation(old_node.public_key(), new_node.public_key(), &t, &p4).is_err());
    }

    #[test]
    fn identity_persistence_0600_and_redacted_debug() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("nested").join("node-identity.key");

        let kp1 = HybridKeypair::load_or_generate(&path).unwrap();
        let kp2 = HybridKeypair::load_or_generate(&path).unwrap();
        assert_eq!(kp1.public_key(), kp2.public_key());
        assert_eq!(kp1.node_id(), kp2.node_id());
        assert!(kp1.node_id().as_str().starts_with("node_"));
        assert_eq!(kp1.node_id().as_str().len(), "node_".len() + 16);
        assert!(kp1.hub_id().as_str().starts_with("hub_"));
        assert_eq!(kp1.hub_id().as_str().len(), "hub_".len() + 16);

        let dbg = format!("{kp1:?}");
        assert!(dbg.contains("[redacted]"));
        assert!(!dbg.contains("pkcs8"));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn join_token_roundtrip_and_secret_hash() {
        let hub = HybridKeypair::generate().unwrap();
        let tls_fp = [0xabu8; 32];
        let secret = random_bytes_32().unwrap();
        let hash = hash_enrollment_secret(&secret);
        assert!(verify_enrollment_secret_hash(&secret, &hash));
        let mut wrong = secret;
        wrong[0] ^= 0x01;
        assert!(!verify_enrollment_secret_hash(&wrong, &hash));

        let token = JoinToken::from_parts(
            "wss://hub.example.com:7443/v2/node",
            hub.public_key(),
            &tls_fp,
            &secret,
        )
        .unwrap();
        let dbg = format!("{token:?}");
        assert!(dbg.contains("[redacted]"));
        assert!(!dbg.contains(&token.secret));

        let encoded = token.encode().unwrap();
        assert!(encoded.starts_with(JOIN_TOKEN_PREFIX));
        assert!(!encoded.contains('\n'));
        let decoded = JoinToken::decode(&encoded).unwrap();
        assert_eq!(decoded, token);
        assert_eq!(decoded.hub_tls_sha256_bytes().unwrap(), tls_fp);
        assert_eq!(decoded.secret_bytes().unwrap(), secret);

        // Tampered hub_id fails decode validation.
        let mut bad = token.clone();
        bad.hub_id = HubId("hub_0000000000000000".into());
        assert!(bad.validate().is_err());

        // Plain ws:// scheme, userinfo, query, fragment, oversized URL/token rejected.
        for bad_u in [
            "ws://hub.example.com:7443/v2/node",
            "wss://user:pass@hub.example.com:7443/v2/node",
            "wss://hub.example.com:7443/v2/node?x=1",
            "wss://hub.example.com:7443/v2/node#frag",
            &format!(
                "wss://hub.example.com:7443/{}",
                "a".repeat(MAX_JOIN_URL_BYTES)
            ),
        ] {
            assert!(
                JoinToken::from_parts(bad_u, hub.public_key(), &tls_fp, &secret).is_err(),
                "expected rejection for url {bad_u:?}"
            );
        }

        let huge_token = format!("{JOIN_TOKEN_PREFIX}{}", "A".repeat(MAX_JOIN_TOKEN_BYTES));
        assert!(JoinToken::decode(&huge_token).is_err());

        // decode_hex_32 rejects '+' signs that Rust's from_str_radix would otherwise accept.
        let plus_hex = format!("+a{}", "0".repeat(62));
        assert!(decode_hex_32(&plus_hex).is_err());
        let minus_hex = format!("-a{}", "0".repeat(62));
        assert!(decode_hex_32(&minus_hex).is_err());

        // write_atomic_file refuses symlinked parent directory.
        #[cfg(unix)]
        {
            let tmp = tempfile::tempdir().unwrap();
            let real_dir = tmp.path().join("real");
            let sym_dir = tmp.path().join("sym");
            fs::create_dir(&real_dir).unwrap();
            std::os::unix::fs::symlink(&real_dir, &sym_dir).unwrap();
            assert!(write_atomic_file(&sym_dir.join("id.key"), b"test", 0o600).is_err());
        }
    }
}
