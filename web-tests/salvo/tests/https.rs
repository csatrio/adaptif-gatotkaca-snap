//! A server of salvo's over TLS, all of it on snap.

#![cfg(any(feature = "ring", feature = "aws"))]

use std::io::{Read, Write};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use adaptif_gatotkaca_snap::SnapHandle;
use reqwest::{Client, StatusCode, Version};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use salvo::conn::Acceptor;
use salvo::conn::rustls::{Keycert, RustlsConfig};
use salvo::prelude::*;
use salvo::serve_static::StaticDir;

#[handler]
async fn hello(request: &mut Request) -> String {
    assert!(SnapHandle::try_current().is_some(), "not on snap");
    format!("{:?}", request.version())
}

#[handler]
async fn echo(request: &mut Request, response: &mut Response) {
    let body = request.payload_with_max_size(8 << 20).await.unwrap().clone();
    // Another task than that of the connection.
    let body = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(5)).await;
        body
    });
    response.write_body(body.await.unwrap()).unwrap();
}

fn provider() -> CryptoProvider {
    #[cfg(feature = "ring")]
    return rustls::crypto::ring::default_provider();
    #[cfg(not(feature = "ring"))]
    rustls::crypto::aws_lc_rs::default_provider()
}

/// Its address, and whom to trust.
async fn serve(files: &str) -> (SocketAddr, CertificateDer<'static>) {
    // `reqwest` and salvo ask for the one of the process.
    let _ = provider().install_default();
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let config = RustlsConfig::new(Keycert::new().cert(certified.cert.pem()).key(certified.signing_key.serialize_pem()));
    let acceptor = TcpListener::new("127.0.0.1:0").rustls(config).bind().await;
    let addr = acceptor.holdings()[0].local_addr.clone().into_std().unwrap();
    let router = Router::new()
        .get(hello)
        .push(Router::with_path("echo").post(echo))
        .push(Router::with_path("files/{*path}").get(StaticDir::new([files.to_owned()])));
    tokio::spawn(Server::new(acceptor).serve(router));
    (addr, certified.cert.der().clone())
}

fn client(addr: SocketAddr, trusted: &CertificateDer<'_>) -> reqwest::ClientBuilder {
    let trusted = reqwest::Certificate::from_der(trusted).unwrap();
    Client::builder().tls_certs_only([trusted]).resolve("localhost", addr).timeout(Duration::from_secs(20))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn it_answers_over_http1_and_http2() {
    let folder = std::env::temp_dir().join(format!("snap-salvo-{}", std::process::id()));
    std::fs::create_dir_all(&folder).unwrap();
    let file: Vec<u8> = (0..300_000_u32).map(|number| (number % 251) as u8).collect();
    std::fs::write(folder.join("some.bin"), &file).unwrap();
    let (addr, trusted) = serve(folder.to_str().unwrap()).await;
    let url = format!("https://localhost:{}", addr.port());
    let big = vec![7_u8; 3 << 20];
    for (client, version) in [(client(addr, &trusted).http1_only(), Version::HTTP_11), (client(addr, &trusted), Version::HTTP_2)] {
        let client = client.build().unwrap();
        let answer = client.get(&url).send().await.unwrap();
        assert_eq!((answer.status(), answer.version()), (StatusCode::OK, version));
        assert_eq!(answer.text().await.unwrap(), format!("{version:?}"));
        let post = || async { client.post(format!("{url}/echo")).body(big.clone()).send().await.unwrap().bytes().await.unwrap() };
        let (one, two, three) = tokio::join!(post(), post(), post());
        assert!([one, two, three].iter().all(|echoed| *echoed == big));
        assert!(client.get(format!("{url}/files/some.bin")).send().await.unwrap().bytes().await.unwrap() == file);
        assert_eq!(client.get(format!("{url}/files/none")).send().await.unwrap().status(), StatusCode::NOT_FOUND);
    }
    std::fs::remove_dir_all(&folder).unwrap();
}

/// A client that has nothing of this repository: rustls on std's sockets.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn it_answers_a_client_on_std() {
    let (addr, trusted) = serve(".").await;
    let answer = tokio::task::spawn_blocking(move || {
        let mut roots = RootCertStore::empty();
        roots.add(trusted).unwrap();
        let config = ClientConfig::builder_with_provider(Arc::new(provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let session = ClientConnection::new(Arc::new(config), ServerName::try_from("localhost").unwrap()).unwrap();
        let mut stream = StreamOwned::new(session, std::net::TcpStream::connect(addr).unwrap());
        stream.sock.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        stream.write_all(b"GET / HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n").unwrap();
        let mut answer = String::new();
        // It ends in order, with a `close_notify`: without one this is an error.
        stream.read_to_string(&mut answer).unwrap();
        answer
    });
    let answer = answer.await.unwrap();
    assert!(answer.starts_with("HTTP/1.1 200") && answer.ends_with("\r\n\r\nHTTP/1.1"), "{answer}");
}

#[tokio::test]
async fn a_client_that_does_not_trust_it_is_refused_and_the_server_goes_on() {
    let (addr, trusted) = serve(".").await;
    let url = format!("https://localhost:{}", addr.port());
    let other = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    assert!(client(addr, other.cert.der()).build().unwrap().get(&url).send().await.unwrap_err().is_connect());
    // One that never says anything does not keep others waiting.
    let _silent = std::net::TcpStream::connect(addr).unwrap();
    assert!(client(addr, &trusted).build().unwrap().get(&url).send().await.unwrap().status().is_success());
}
