use super::*;
use crate::api::jwks::{jwks_client_builder, TEST_WORKLOAD_JWKS_CLIENT};
use std::convert::Infallible;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    RwLock,
};
use tokio_rustls::rustls::{self, pki_types::PrivatePkcs8KeyDer};

type KeyServer = (
    String,
    reqwest::Client,
    Arc<RwLock<String>>,
    Arc<AtomicUsize>,
    tokio::task::JoinHandle<()>,
);

async fn loopback_key_server(initial: String) -> KeyServer {
    use http_body_util::Full;
    use hyper::{server::conn::http1, service::service_fn, Response};
    use hyper_util::rt::TokioIo;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let certificate = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let tls = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![certificate.cert.der().clone()],
        PrivatePkcs8KeyDer::from(certificate.signing_key.serialize_der()).into(),
    )
    .unwrap();
    let root = reqwest::Certificate::from_der(certificate.cert.der()).unwrap();
    let client = jwks_client_builder(true)
        .tls_certs_merge([root])
        .no_proxy()
        .resolve("localhost", address)
        .build()
        .unwrap();
    let keys = Arc::new(RwLock::new(initial));
    let requests = Arc::new(AtomicUsize::new(0));
    let task = tokio::spawn({
        let keys = Arc::clone(&keys);
        let requests = Arc::clone(&requests);
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls));
        async move {
            while let Ok((stream, _)) = listener.accept().await {
                let acceptor = acceptor.clone();
                let keys = Arc::clone(&keys);
                let requests = Arc::clone(&requests);
                tokio::spawn(async move {
                    let tls = acceptor.accept(stream).await.unwrap();
                    let handler =
                        service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                            assert_eq!(request.uri().path(), "/keys");
                            requests.fetch_add(1, Ordering::Relaxed);
                            let body = hyper::body::Bytes::from(keys.read().unwrap().clone());
                            async move { Ok::<_, Infallible>(Response::new(Full::new(body))) }
                        });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(tls), handler)
                        .await;
                });
            }
        }
    });
    (
        format!("https://localhost:{}/keys", address.port()),
        client,
        keys,
        requests,
        task,
    )
}

#[tokio::test]
async fn should_refresh_each_workload_issuers_keys_on_rotation() {
    // Arrange
    let aws = Fixture::new();
    let aws_claims = aws.claims();
    let (entra, entra_claims) = providers::azure_fixture(AzureVersion::V2);

    for (mut fixture, claims) in [(aws, aws_claims), (entra, entra_claims)] {
        let (url, client, keys, requests, server) =
            loopback_key_server(key_set(KID, &fixture.signing_key)).await;
        Arc::get_mut(&mut fixture.trust)
            .unwrap()
            .issuers
            .get_mut(&fixture.issuer)
            .unwrap()
            .jwks_url = url;
        let next_key = RsaKeyPair::generate(KeySize::Rsa2048).unwrap();
        let initial = fixture.sign(&claims);
        let rotated = sign("rotated-key", &next_key, &claims);

        // Act
        let (original, replacement, retired) = TEST_WORKLOAD_JWKS_CLIENT
            .scope(client, async {
                let original = fixture.trust.verify(&initial, &fixture.issuer).await;
                *keys.write().unwrap() = key_set("rotated-key", &next_key);
                let replacement = fixture.trust.verify(&rotated, &fixture.issuer).await;
                let retired = fixture.trust.verify(&initial, &fixture.issuer).await;
                (original, replacement, retired)
            })
            .await;

        // Assert
        assert_eq!(
            original.unwrap().claims.sub,
            replacement.unwrap().claims.sub
        );
        assert!(retired.is_err());
        assert_eq!(requests.load(Ordering::Relaxed), 2);
        server.abort();
    }
}
