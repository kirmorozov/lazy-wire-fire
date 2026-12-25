//! Local certificates and a TLS peer shared by the target wire tests.
//!
//! The peer deliberately stops after the TLS handshake unless a test asks for a small
//! application-level conversation. A later protocol error is therefore distinguishable from a
//! certificate or host-name error without running a shared broker.
#![allow(dead_code)]

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

pub struct Ca {
    params: CertificateParams,
    key: KeyPair,
    cert: rcgen::Certificate,
}

pub fn new_ca(name: &str) -> Ca {
    let mut params = CertificateParams::default();
    params.distinguished_name.push(DnType::CommonName, name);
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let key = KeyPair::generate().unwrap();
    let cert = params.self_signed(&key).unwrap();
    Ca { params, key, cert }
}

pub fn leaf(ca: &Ca, names: &[&str]) -> (rcgen::Certificate, KeyPair) {
    let mut params =
        CertificateParams::new(names.iter().map(|n| n.to_string()).collect::<Vec<_>>()).unwrap();
    params
        .distinguished_name
        .push(DnType::CommonName, "lazywf test leaf");
    let key = KeyPair::generate().unwrap();
    let issuer = Issuer::from_params(&ca.params, &ca.key);
    let cert = params.signed_by(&key, &issuer).unwrap();
    (cert, key)
}

pub fn self_signed(names: &[&str]) -> (rcgen::Certificate, KeyPair) {
    let params =
        CertificateParams::new(names.iter().map(|n| n.to_string()).collect::<Vec<_>>()).unwrap();
    let key = KeyPair::generate().unwrap();
    let cert = params.self_signed(&key).unwrap();
    (cert, key)
}

/// A CA file guard: target configuration reads CA files, so the test writes only a temporary PEM
/// and removes it when the guard goes out of scope.
pub struct CaFile {
    path: std::path::PathBuf,
}

static NEXT_CA_FILE: AtomicU64 = AtomicU64::new(1);

pub fn ca_file(ca: &Ca) -> CaFile {
    let id = NEXT_CA_FILE.fetch_add(1, Ordering::Relaxed);
    let path =
        std::env::temp_dir().join(format!("lazywf-tls-test-{}-{id}.pem", std::process::id()));
    std::fs::write(&path, ca.cert.pem()).unwrap();
    CaFile { path }
}

impl CaFile {
    pub fn path(&self) -> String {
        self.path.to_string_lossy().into_owned()
    }
}

impl Drop for CaFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

pub fn spec(mode: &str, ca: Option<&CaFile>) -> crate::tls::TlsSpec {
    let mut spec = crate::tls::TlsSpec::parse(Some(mode)).unwrap();
    if let Some(ca) = ca {
        spec.ca = vec![ca.path()];
    }
    spec
}

#[derive(Clone, Copy)]
pub enum Conversation {
    /// Complete TLS and close; the target may then report its own protocol/EOF failure.
    Close,
    /// The small implicit-TLS SMTP greeting and EHLO answer used by the SMTP tests.
    Smtp,
    /// Keep listening and hold a successful TLS connection until the test finishes. This lets a
    /// retrying client see the certificate cause on every attempt instead of a later refused port.
    Hold,
    /// The gRPC dial: negotiate HTTP/2 ALPN and hold the connected stream until the test ends.
    Grpc,
}

pub struct TlsPeer {
    addr: std::net::SocketAddr,
    handshakes: Arc<AtomicUsize>,
    handshake_notify: Arc<tokio::sync::Notify>,
    task: JoinHandle<()>,
    stop: tokio::sync::watch::Sender<bool>,
}

impl TlsPeer {
    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    pub fn handshakes(&self) -> usize {
        self.handshakes.load(Ordering::SeqCst)
    }

    /// Wait until the server has completed its side of a handshake, without assuming that the
    /// client's return and the server task's next poll happen in the same order.
    pub async fn wait_for_handshake(&self) {
        if self.handshakes() == 0 {
            tokio::time::timeout(Duration::from_secs(2), self.handshake_notify.notified())
                .await
                .expect("the local TLS peer did not complete a handshake");
        }
    }

    pub async fn finish(self) {
        let _ = self.stop.send(true);
        tokio::time::timeout(Duration::from_secs(5), self.task)
            .await
            .expect("the local TLS peer did not stop")
            .unwrap();
    }
}

pub async fn tls_peer(
    cert: rcgen::Certificate,
    key: KeyPair,
    conversation: Conversation,
) -> TlsPeer {
    crate::gcp::install_crypto_provider();
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let mut server = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(cert.der().to_vec())],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
        )
        .unwrap();
    if matches!(conversation, Conversation::Grpc) {
        server.alpn_protocols = vec![b"h2".to_vec()];
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server));
    let handshakes = Arc::new(AtomicUsize::new(0));
    let flag = handshakes.clone();
    let handshake_notify = Arc::new(tokio::sync::Notify::new());
    let notify = handshake_notify.clone();
    let (stop, mut stopped) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(async move {
        loop {
            if *stopped.borrow() {
                return;
            }
            let accepted = tokio::select! {
                _ = stopped.changed() => return,
                accepted = listener.accept() => accepted,
            };
            let Ok((tcp, _)) = accepted else {
                return;
            };
            let accepted = tokio::select! {
                _ = stopped.changed() => return,
                accepted = acceptor.accept(tcp) => accepted,
            };
            let Ok(mut tls) = accepted else {
                if matches!(conversation, Conversation::Hold | Conversation::Grpc) {
                    continue;
                }
                return;
            };
            flag.fetch_add(1, Ordering::SeqCst);
            notify.notify_one();
            match conversation {
                Conversation::Close => {
                    let _ = tls.shutdown().await;
                    return;
                }
                Conversation::Smtp => {
                    if tls
                        .write_all(b"220 localhost ESMTP test\r\n")
                        .await
                        .is_err()
                    {
                        return;
                    }
                    let mut buf = [0u8; 1024];
                    let Ok(n) = tls.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    if tls
                        .write_all(b"250-localhost\r\n250 AUTH PLAIN LOGIN\r\n")
                        .await
                        .is_err()
                    {
                        return;
                    }
                    let _ = tls.shutdown().await;
                    return;
                }
                Conversation::Hold | Conversation::Grpc => {
                    let _ = stopped.changed().await;
                    return;
                }
            }
        }
    });
    TlsPeer {
        addr,
        handshakes,
        handshake_notify,
        task,
        stop,
    }
}

pub fn error_message<T>(result: Result<T, anyhow::Error>) -> String {
    match result {
        Ok(_) => panic!("the operation unexpectedly succeeded"),
        Err(e) => format!("{e:#}"),
    }
}

pub fn assert_no_certificate_cause(message: &str) {
    let lower = message.to_ascii_lowercase();
    assert!(
        !lower.contains("certificate")
            && !lower.contains("issuer")
            && !lower.contains("not valid for name")
            && !lower.contains("hostname"),
        "a TLS verification failure reached the test instead of the later protocol result: {message}"
    );
}
