//! Post-quantum hybrid TLS 1.3 (`X25519MLKEM768`) server/client configuration, persistent
//! `rcgen` self-signed Hub certificates, and exact `hub_tls_sha256` leaf pinning.
//!
//! Fingerprint definition: `hub_tls_sha256` is the SHA-256 digest of the leaf X.509 certificate
//! DER bytes (`end_entity.as_ref()`). Both Hub and Node compute this identically.

use crate::node::crypto::{read_regular_file, write_atomic_file, CryptoError};
use aws_lc_rs::constant_time;
use rcgen::{CertificateParams, ExtendedKeyUsagePurpose, KeyPair, PKCS_ECDSA_P256_SHA256};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, NamedGroup, OtherError,
    PeerIncompatible, ProtocolVersion, RootCertStore, ServerConfig, SignatureScheme,
};
use sha2::{Digest, Sha256};
use std::fmt;
use std::fs;
use std::path::Path;
use std::sync::Arc;

const MAX_PEM_BYTES: u64 = 128 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum TlsError {
    #[error("TLS certificate generation failed: {0}")]
    CertGen(String),
    #[error("TLS material invalid: {0}")]
    InvalidMaterial(String),
    #[error("rustls configuration failed: {0}")]
    Rustls(#[from] rustls::Error),
    #[error("TLS persistence error: {0}")]
    Storage(#[from] CryptoError),
}

/// Loaded Hub TLS certificate chain, private key, and SHA-256 leaf DER fingerprint.
pub struct HubTlsMaterial {
    pub certs: Vec<CertificateDer<'static>>,
    pub key: PrivateKeyDer<'static>,
    /// SHA-256 of the leaf certificate DER (`certs[0].as_ref()`).
    pub fingerprint_sha256: [u8; 32],
}

impl fmt::Debug for HubTlsMaterial {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HubTlsMaterial")
            .field("cert_count", &self.certs.len())
            .field(
                "fingerprint_sha256",
                &crate::node::crypto::encode_hex_32(&self.fingerprint_sha256),
            )
            .field("key", &"[redacted]")
            .finish()
    }
}

/// Compute `hub_tls_sha256` as the SHA-256 digest of the leaf X.509 certificate DER bytes.
pub fn cert_sha256(cert_der: &[u8]) -> [u8; 32] {
    let digest = Sha256::digest(cert_der);
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

/// Load a custom Hub TLS certificate chain and private key from PEM files.
pub fn load_custom_hub_cert(cert_path: &Path, key_path: &Path) -> Result<HubTlsMaterial, TlsError> {
    let cert_pem = read_regular_file(cert_path, MAX_PEM_BYTES)?;
    let key_pem = read_regular_file(key_path, MAX_PEM_BYTES)?;
    parse_hub_tls_pem(&cert_pem, &key_pem)
}

fn parse_hub_tls_pem(cert_pem: &[u8], key_pem: &[u8]) -> Result<HubTlsMaterial, TlsError> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| TlsError::InvalidMaterial(format!("invalid certificate PEM: {e}")))?;
    if certs.is_empty() {
        return Err(TlsError::InvalidMaterial(
            "certificate PEM contains no certificates".into(),
        ));
    }
    let key = PrivateKeyDer::from_pem_slice(key_pem)
        .map_err(|e| TlsError::InvalidMaterial(format!("invalid private key PEM: {e}")))?;
    let fingerprint_sha256 = cert_sha256(certs[0].as_ref());
    Ok(HubTlsMaterial {
        certs,
        key,
        fingerprint_sha256,
    })
}

/// Load or atomically generate a persistent ECDSA P-256 self-signed Hub TLS cert/key under
/// `<tls_dir>/{cert.pem,key.pem}` (`key.pem` saved with `0600`).
pub fn load_or_generate_hub_cert(
    tls_dir: &Path,
    san_hosts: &[String],
) -> Result<HubTlsMaterial, TlsError> {
    let cert_path = tls_dir.join("cert.pem");
    let key_path = tls_dir.join("key.pem");

    let cert_exists = fs::symlink_metadata(&cert_path).is_ok();
    let key_exists = fs::symlink_metadata(&key_path).is_ok();
    if cert_exists && key_exists {
        return load_custom_hub_cert(&cert_path, &key_path);
    }
    if cert_exists != key_exists {
        return Err(TlsError::InvalidMaterial(
            "partial TLS state: only one of cert.pem / key.pem exists".into(),
        ));
    }

    let mut sans: Vec<String> = san_hosts.to_vec();
    if sans.is_empty() {
        sans.push("localhost".into());
        sans.push("127.0.0.1".into());
        sans.push("::1".into());
    }
    let mut params = CertificateParams::new(sans)
        .map_err(|e| TlsError::CertGen(format!("invalid SAN list: {e}")))?;
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let key_pair = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)
        .map_err(|e| TlsError::CertGen(format!("ECDSA P-256 key generation failed: {e}")))?;
    let cert = params
        .self_signed(&key_pair)
        .map_err(|e| TlsError::CertGen(format!("self-signed cert generation failed: {e}")))?;

    let cert_pem = cert.pem();
    let key_pem = key_pair.serialize_pem();
    write_atomic_file(&key_path, key_pem.as_bytes(), 0o600)?;
    write_atomic_file(&cert_path, cert_pem.as_bytes(), 0o644)?;
    parse_hub_tls_pem(cert_pem.as_bytes(), key_pem.as_bytes())
}

/// Build an `aws-lc-rs` `CryptoProvider` configured for `X25519MLKEM768`.
///
/// When `require_pq_kx` is `true` (default), `X25519MLKEM768` is the ONLY enabled key exchange
/// group, so classical-only peers fail the TLS 1.3 handshake.
/// When `require_pq_kx` is `false`, `X25519MLKEM768` is prioritized first with classical fallback
/// (for explicit TLS-terminating reverse proxies).
pub fn pq_crypto_provider(require_pq_kx: bool) -> CryptoProvider {
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    if require_pq_kx {
        provider.kx_groups = vec![rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768];
    } else {
        let mut groups = vec![rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768];
        for g in provider.kx_groups {
            if g.name() != NamedGroup::X25519MLKEM768 {
                groups.push(g);
            }
        }
        provider.kx_groups = groups;
    }
    provider
}

/// Build Hub's TLS 1.3-only `ServerConfig`.
pub fn build_server_config(
    material: &HubTlsMaterial,
    require_pq_kx: bool,
) -> Result<Arc<ServerConfig>, TlsError> {
    let provider = Arc::new(pq_crypto_provider(require_pq_kx));
    let config = ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_no_client_auth()
        .with_single_cert(material.certs.clone(), material.key.clone_key())?;
    Ok(Arc::new(config))
}

/// Client server-certificate trust policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientTlsTrust {
    /// Pin the exact SHA-256 of the Hub leaf certificate DER (`hub_tls_sha256`).
    PinnedCertSha256([u8; 32]),
    /// Verify against standard WebPKI root CAs (for custom CA-signed Hub certs / reverse proxies).
    WebPkiRoots,
}

#[derive(Debug)]
struct PinMismatchError;

impl fmt::Display for PinMismatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("hub TLS leaf certificate SHA-256 pin mismatch")
    }
}

impl std::error::Error for PinMismatchError {}

#[derive(Debug)]
struct PinnedServerCertVerifier {
    expected_sha256: [u8; 32],
    provider: Arc<CryptoProvider>,
}

impl PinnedServerCertVerifier {
    fn new(expected_sha256: [u8; 32], provider: Arc<CryptoProvider>) -> Self {
        Self {
            expected_sha256,
            provider,
        }
    }
}

impl ServerCertVerifier for PinnedServerCertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let actual = cert_sha256(end_entity.as_ref());
        if constant_time::verify_slices_are_equal(&actual, &self.expected_sha256).is_ok() {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(rustls::Error::InvalidCertificate(CertificateError::Other(
                OtherError(Arc::new(PinMismatchError)),
            )))
        }
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::PeerIncompatible(
            PeerIncompatible::Tls12NotOffered,
        ))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Build Node's TLS 1.3-only `ClientConfig` with pinned `hub_tls_sha256` or WebPKI roots.
pub fn build_client_config(
    trust: ClientTlsTrust,
    require_pq_kx: bool,
) -> Result<Arc<ClientConfig>, TlsError> {
    let provider = Arc::new(pq_crypto_provider(require_pq_kx));
    let builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(&[&rustls::version::TLS13])?;
    let config = match trust {
        ClientTlsTrust::PinnedCertSha256(expected) => builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(PinnedServerCertVerifier::new(
                expected, provider,
            )))
            .with_no_client_auth(),
        ClientTlsTrust::WebPkiRoots => {
            let roots = RootCertStore {
                roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
            };
            builder.with_root_certificates(roots).with_no_client_auth()
        }
    };
    Ok(Arc::new(config))
}

/// Summary of negotiated TLS parameters on a completed stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NegotiatedTlsInfo {
    pub protocol_version: Option<ProtocolVersion>,
    pub kx_group: Option<NamedGroup>,
}

impl NegotiatedTlsInfo {
    pub fn from_client_conn(conn: &rustls::ClientConnection) -> Self {
        Self {
            protocol_version: conn.protocol_version(),
            kx_group: conn.negotiated_key_exchange_group().map(|g| g.name()),
        }
    }

    pub fn from_server_conn(conn: &rustls::ServerConnection) -> Self {
        Self {
            protocol_version: conn.protocol_version(),
            kx_group: conn.negotiated_key_exchange_group().map(|g| g.name()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_rustls::{TlsAcceptor, TlsConnector};

    #[tokio::test]
    async fn loopback_pq_tls13_handshake_pinning_and_classical_rejection() {
        let tmp = tempfile::tempdir().unwrap();
        let tls_dir = tmp.path().join("node-tls");

        // Persistent cert generation + reload stability.
        let mat1 = load_or_generate_hub_cert(&tls_dir, &["localhost".into()]).unwrap();
        let mat2 = load_or_generate_hub_cert(&tls_dir, &["localhost".into()]).unwrap();
        assert_eq!(mat1.fingerprint_sha256, mat2.fingerprint_sha256);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let key_mode = fs::metadata(tls_dir.join("key.pem"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(key_mode, 0o600);
        }

        // 1. Strict PQ server + pinned PQ client -> TLS 1.3 + X25519MLKEM768.
        let server_cfg = build_server_config(&mat1, true).unwrap();
        let acceptor = TlsAcceptor::from(server_cfg);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server_task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut tls = acceptor.accept(tcp).await.unwrap();
            let info = NegotiatedTlsInfo::from_server_conn(tls.get_ref().1);
            let mut buf = [0u8; 4];
            tls.read_exact(&mut buf).await.unwrap();
            tls.write_all(b"pong").await.unwrap();
            tls.shutdown().await.unwrap();
            (info, buf)
        });

        let client_cfg = build_client_config(
            ClientTlsTrust::PinnedCertSha256(mat1.fingerprint_sha256),
            true,
        )
        .unwrap();
        let connector = TlsConnector::from(client_cfg);
        let tcp = TcpStream::connect(addr).await.unwrap();
        let server_name = ServerName::try_from("localhost").unwrap();
        let mut client_tls = connector.connect(server_name, tcp).await.unwrap();
        let client_info = NegotiatedTlsInfo::from_client_conn(client_tls.get_ref().1);
        client_tls.write_all(b"ping").await.unwrap();
        let mut reply = [0u8; 4];
        client_tls.read_exact(&mut reply).await.unwrap();

        let (server_info, got) = server_task.await.unwrap();
        assert_eq!(&got, b"ping");
        assert_eq!(&reply, b"pong");
        assert_eq!(client_info.protocol_version, Some(ProtocolVersion::TLSv1_3));
        assert_eq!(client_info.kx_group, Some(NamedGroup::X25519MLKEM768));
        assert_eq!(server_info.protocol_version, Some(ProtocolVersion::TLSv1_3));
        assert_eq!(server_info.kx_group, Some(NamedGroup::X25519MLKEM768));

        // 2. Wrong hub_tls_sha256 pin MUST be rejected.
        let mut wrong_fp = mat1.fingerprint_sha256;
        wrong_fp[0] ^= 0xff;
        let bad_pin_cfg =
            build_client_config(ClientTlsTrust::PinnedCertSha256(wrong_fp), true).unwrap();
        let server_cfg2 = build_server_config(&mat1, true).unwrap();
        let acceptor2 = TlsAcceptor::from(server_cfg2);
        let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr2 = listener2.local_addr().unwrap();
        let srv2 = tokio::spawn(async move {
            let (tcp, _) = listener2.accept().await.unwrap();
            let _ = acceptor2.accept(tcp).await;
        });
        let tcp2 = TcpStream::connect(addr2).await.unwrap();
        let res = TlsConnector::from(bad_pin_cfg)
            .connect(ServerName::try_from("localhost").unwrap(), tcp2)
            .await;
        assert!(res.is_err(), "wrong hub_tls_sha256 pin must fail handshake");
        let _ = srv2.await;

        // 3. Classical-only client MUST be rejected when server has require_pq_kx: true.
        let mut classical_provider = rustls::crypto::aws_lc_rs::default_provider();
        classical_provider
            .kx_groups
            .retain(|g| g.name() != NamedGroup::X25519MLKEM768);
        let classical_provider = Arc::new(classical_provider);
        let classical_client_cfg = Arc::new(
            ClientConfig::builder_with_provider(Arc::clone(&classical_provider))
                .with_protocol_versions(&[&rustls::version::TLS13])
                .unwrap()
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(PinnedServerCertVerifier::new(
                    mat1.fingerprint_sha256,
                    classical_provider,
                )))
                .with_no_client_auth(),
        );
        let server_cfg3 = build_server_config(&mat1, true).unwrap();
        let acceptor3 = TlsAcceptor::from(server_cfg3);
        let listener3 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr3 = listener3.local_addr().unwrap();
        let srv3 = tokio::spawn(async move {
            let (tcp, _) = listener3.accept().await.unwrap();
            acceptor3.accept(tcp).await
        });
        let tcp3 = TcpStream::connect(addr3).await.unwrap();
        let cli_res = TlsConnector::from(classical_client_cfg)
            .connect(ServerName::try_from("localhost").unwrap(), tcp3)
            .await;
        let srv_res = srv3.await.unwrap();
        assert!(
            cli_res.is_err() || srv_res.is_err(),
            "classical-only client must fail when require_pq_kx=true"
        );
    }
}
