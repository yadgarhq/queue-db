//! The rig for the caller gate: the REAL `QueueDbService` served through
//! `boot::server`, the one function `main` builds its server with, and a
//! client that dials it as the holder of a named leaf.
//!
//! The leaves are shaped as `platform` issues them (a common name
//! `<module>-caller`, a dNSName SAN equal to it, `clientAuth`), from ONE
//! authority. Every leaf verifies; only the name differs. That is the point:
//! mTLS says "one of ours", and the gate reads WHICH one (ADR-0936).
//!
//! The pool is lazy and points at a port nothing listens on, so any handler
//! that reached the store would answer from the pool, not from the gate.

#![allow(dead_code)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose,
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};
use tonic::{Code, Request};
use tonic_prost::ProstCodec;
use yadgar_queue_db::boot;
use yadgar_queue_db::pb::yadgar::queue::v1::queue_db_service_server::QueueDbServiceServer;
use yadgar_queue_db::pb::yadgar::queue::v1::*;
use yadgar_queue_db::service::QueueDb;

pub const PACKAGE_SERVICE: &str = "/yadgar.queue.v1.QueueDbService";
const SERVED_NAME: &str = "localhost";

/// The chart's shipped `server.limits` (ADR-1006). The library has no
/// default, so a test that builds a server states them.
pub fn limits() -> boot::ServerLimits {
    boot::limits(|key| {
        match key {
            "LISTEN_MAX_CONCURRENT_STREAMS" => Some("256"),
            "LISTEN_KEEPALIVE_INTERVAL_SECS" => Some("30"),
            "LISTEN_KEEPALIVE_TIMEOUT_SECS" => Some("10"),
            "LISTEN_MAX_HEADER_LIST_BYTES" => Some("16384"),
            "LISTEN_MAX_CONNECTION_AGE_SECS" => Some("1800"),
            _ => None,
        }
        .map(str::to_string)
    })
    .expect("the chart's shipped limits are in range")
}

/// The service as `main` builds it, over a pool that never connects.
pub fn service() -> QueueDb {
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .acquire_timeout(Duration::from_secs(1))
        .connect_lazy("mysql://nobody:nothing@127.0.0.1:1/nowhere")
        .expect("a lazy pool never connects");
    QueueDb::new(pool, bounds())
}

/// The chart's shipped intake and notice bounds ("Request bounds").
pub fn bounds() -> boot::Bounds {
    boot::bounds(|key| {
        match key {
            "INTAKE_MAX_JOBS" => Some("100000"),
            "INTAKE_PER_PROJECT_MAX_JOBS" => Some("1000"),
            "INTAKE_PER_PROJECT_MAX_BYTES" => Some("67108864"),
            "NOTICES_PER_PROJECT_CAP" => Some("100"),
            "NOTICES_ORIGIN_WINDOW_SECONDS" => Some("600"),
            _ => None,
        }
        .map(str::to_string)
    })
    .expect("the chart's shipped bounds are in range")
}

/// One authority, its serving leaf, and a way to mint named client leaves.
pub struct Pki {
    issuer: CertifiedIssuer<'static, KeyPair>,
    cert_pem: String,
    key_pem: String,
}

impl Pki {
    pub fn new() -> Self {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        params
            .distinguished_name
            .push(DnType::CommonName, "queue-db caller-gate test authority");
        let issuer = CertifiedIssuer::self_signed(params, key).unwrap();

        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec![SERVED_NAME.to_string()]).unwrap();
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        let cert = params.signed_by(&key, &issuer).unwrap();
        Self {
            issuer,
            cert_pem: cert.pem(),
            key_pem: key.serialize_pem(),
        }
    }

    /// A client leaf as `platform` issues one: `commonName: <module>-caller`.
    pub fn client(&self, common_name: &str) -> Identity {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec![common_name.to_string()]).unwrap();
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        params
            .distinguished_name
            .push(DnType::CommonName, common_name);
        let cert = params.signed_by(&key, &self.issuer).unwrap();
        Identity::from_pem(cert.pem(), key.serialize_pem())
    }
}

impl Default for Pki {
    fn default() -> Self {
        Self::new()
    }
}

/// A PEM file removed on drop, named per test so parallel cases never share.
pub struct TempPem(PathBuf);

impl TempPem {
    fn new(test: &str, what: &str, body: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "queue-db-caller-gate-{}-{test}-{what}.pem",
            std::process::id()
        ));
        std::fs::write(&path, body).unwrap();
        Self(path)
    }
}

impl Drop for TempPem {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Serve the REAL `QueueDbService` through `boot::server`, with TLS and the
/// client-auth mode `client_auth` (`required` or `optional`). Returns the
/// port and the files the listener reads.
pub async fn serve_tls(test: &str, pki: &Pki, client_auth: &str) -> (u16, [TempPem; 3]) {
    serve_tls_with(test, pki, client_auth, service()).await
}

/// [`serve_tls`] around a stated `QueueDb`, for a test that needs a real
/// engine behind the handler (QU4 criterion 13 through the handler).
pub async fn serve_tls_with(
    test: &str,
    pki: &Pki,
    client_auth: &str,
    db: QueueDb,
) -> (u16, [TempPem; 3]) {
    let cert = TempPem::new(test, "cert", &pki.cert_pem);
    let key = TempPem::new(test, "key", &pki.key_pem);
    let ca = TempPem::new(test, "ca", &pki.issuer.pem());
    let (c, k, a) = (
        cert.0.display().to_string(),
        key.0.display().to_string(),
        ca.0.display().to_string(),
    );
    let mode = client_auth.to_string();
    let tls = boot::listener(|name| match name {
        "LISTEN_TLS_ENABLED" => Some("1".to_string()),
        "LISTEN_TLS_CERT_FILE" => Some(c.clone()),
        "LISTEN_TLS_KEY_FILE" => Some(k.clone()),
        "LISTEN_TLS_CLIENT_AUTH" => Some(mode.clone()),
        "LISTEN_TLS_CLIENT_CA_FILE" => Some(a.clone()),
        _ => None,
    })
    .unwrap()
    .unwrap();

    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    let router = boot::server(Some(&tls), &limits())
        .unwrap()
        .add_service(QueueDbServiceServer::new(db));
    tokio::spawn(async move {
        let _ = router
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    (port, [cert, key, ca])
}

/// Serve the REAL `QueueDbService` through `boot::server` in CLEARTEXT
/// (`LISTEN_TLS_ENABLED=0`, `LISTEN_TLS_CLIENT_AUTH=off`). Returns a channel.
pub async fn serve_cleartext() -> Channel {
    let tls = boot::listener(|name| match name {
        "LISTEN_TLS_ENABLED" => Some("0".to_string()),
        "LISTEN_TLS_CLIENT_AUTH" => Some("off".to_string()),
        _ => None,
    })
    .unwrap();
    assert!(tls.is_none(), "an explicit 0 with `off` is cleartext");
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let router = boot::server(None, &limits())
        .unwrap()
        .add_service(QueueDbServiceServer::new(service()));
    tokio::spawn(async move {
        let _ = router
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .expect("connect")
}

/// A channel to `port` over TLS, presenting `identity` when it is `Some`.
pub async fn dial(port: u16, pki: &Pki, identity: Option<Identity>) -> Channel {
    let mut tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(pki.issuer.pem()))
        .domain_name(SERVED_NAME);
    if let Some(identity) = identity {
        tls = tls.identity(identity);
    }
    Endpoint::from_shared(format!("https://127.0.0.1:{port}"))
        .unwrap()
        .connect_timeout(Duration::from_secs(10))
        .tls_config(tls)
        .unwrap()
        .connect()
        .await
        .expect("the handshake completes")
}

/// Call `method` with `request` and return the code and message it answered.
pub async fn call<Req, Resp>(channel: &Channel, method: &str, request: Req) -> (Code, String)
where
    Req: prost::Message + Send + Sync + 'static,
    Resp: prost::Message + Default + Send + Sync + 'static,
{
    let mut grpc = tonic::client::Grpc::new(channel.clone());
    grpc.ready().await.expect("ready");
    let path = PathAndQuery::try_from(format!("{PACKAGE_SERVICE}/{method}")).expect("path");
    let answer = grpc
        .unary::<Req, Resp, _>(Request::new(request), path, ProstCodec::default())
        .await;
    match answer {
        Ok(_) => (Code::Ok, String::new()),
        Err(status) => (status.code(), status.message().to_string()),
    }
}

/// Every declared RPC, called once with an empty request: (method, answer).
pub async fn every_rpc(ch: &Channel) -> Vec<(&'static str, (Code, String))> {
    vec![
        (
            "ClaimNotices",
            call::<_, ClaimNoticesResponse>(ch, "ClaimNotices", ClaimNoticesRequest::default())
                .await,
        ),
        (
            "AckNotices",
            call::<_, AckNoticesResponse>(ch, "AckNotices", AckNoticesRequest::default()).await,
        ),
        (
            "PublishNotice",
            call::<_, PublishNoticeResponse>(ch, "PublishNotice", PublishNoticeRequest::default())
                .await,
        ),
        (
            "EnqueueWrite",
            call::<_, EnqueueWriteResponse>(ch, "EnqueueWrite", EnqueueWriteRequest::default())
                .await,
        ),
        (
            "ClaimWrites",
            call::<_, ClaimWritesResponse>(ch, "ClaimWrites", ClaimWritesRequest::default()).await,
        ),
        (
            "SettleWrites",
            call::<_, SettleWritesResponse>(ch, "SettleWrites", SettleWritesRequest::default())
                .await,
        ),
        (
            "DeliverNotices",
            call::<_, DeliverNoticesResponse>(
                ch,
                "DeliverNotices",
                DeliverNoticesRequest::default(),
            )
            .await,
        ),
    ]
}

/// `DeliverNotices` with a `grpc-timeout` of `timeout` (none when `None`):
/// the notices answered, or the code and message refused.
pub async fn deliver_within(
    channel: &Channel,
    request: DeliverNoticesRequest,
    timeout: Option<Duration>,
) -> Result<Vec<Notice>, (Code, String)> {
    let mut grpc = tonic::client::Grpc::new(channel.clone());
    grpc.ready().await.expect("ready");
    let path = PathAndQuery::try_from(format!("{PACKAGE_SERVICE}/DeliverNotices")).expect("path");
    let mut req = Request::new(request);
    if let Some(t) = timeout {
        req.set_timeout(t);
    }
    grpc.unary::<_, DeliverNoticesResponse, _>(req, path, ProstCodec::default())
        .await
        .map(|r| r.into_inner().notices)
        .map_err(|s| (s.code(), s.message().to_string()))
}
