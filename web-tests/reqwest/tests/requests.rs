//! Requests of reqwest, on snap, to a server made of std's sockets and threads.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::time::Duration;

use adaptif_gatotkaca_snap::{RuntimeConfig, SnapRuntime};
use reqwest::{Body, Client, multipart};
use tokio::runtime::Runtime;

const LIMIT: Duration = Duration::from_secs(20);

/// Answers each request on `stream` with its first line and its body. `/slow` gets no answer.
fn serve(stream: impl Read + Write) {
    let mut stream = BufReader::new(stream);
    loop {
        let (mut first, mut line, mut length, mut chunked) = (String::new(), String::new(), 0, false);
        if stream.read_line(&mut first).unwrap_or(0) == 0 {
            return;
        }
        while stream.read_line(&mut line).unwrap() > 2 {
            let header = line.to_ascii_lowercase();
            if let Some(value) = header.strip_prefix("content-length:") {
                length = value.trim().parse().unwrap();
            }
            chunked |= header.starts_with("transfer-encoding: chunked");
            line.clear();
        }
        let mut body = vec![0; length];
        stream.read_exact(&mut body).unwrap();
        while chunked {
            line.clear();
            stream.read_line(&mut line).unwrap();
            let size = usize::from_str_radix(line.trim(), 16).unwrap();
            let mut chunk = vec![0; size + 2];
            stream.read_exact(&mut chunk).unwrap();
            body.extend_from_slice(&chunk[..size]);
            chunked = size > 0;
        }
        if first.contains("/slow") {
            std::thread::sleep(LIMIT);
        }
        let answer = [first.trim_end().as_bytes(), b"\n", &body].concat();
        write!(stream.get_mut(), "HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n", answer.len()).unwrap();
        stream.get_mut().write_all(&answer).unwrap();
    }
}

fn server() -> String {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    std::thread::spawn(move || listener.incoming().for_each(|stream| drop(std::thread::spawn(|| serve(stream.unwrap())))));
    format!("http://localhost:{}", addr.port())
}

/// With what sets options on the socket before it connects.
fn client() -> Client {
    Client::builder()
        .no_proxy()
        .timeout(LIMIT)
        .connect_timeout(LIMIT)
        .tcp_keepalive(LIMIT)
        .local_address(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST))
        .build()
        .unwrap()
}

/// More than one read of a file, and more than a socket's buffers.
fn file(name: &str) -> (std::path::PathBuf, Vec<u8>) {
    let path = std::env::temp_dir().join(format!("snap-reqwest-{}-{name}", std::process::id()));
    let bytes: Vec<u8> = (0..5_000_000_u32).map(|n| (n % 251) as u8).collect();
    std::fs::write(&path, &bytes).unwrap();
    (path, bytes)
}

#[test]
fn many_requests_at_once_and_on_kept_connections() {
    let url = server();
    Runtime::new().unwrap().block_on(async {
        let client = client();
        for _ in 0..3 {
            let requests: Vec<_> = (0..50)
                .map(|n| {
                    let request = client.post(format!("{url}/{n}")).json(&[n]);
                    (n, tokio::spawn(async move { request.send().await.unwrap().text().await.unwrap() }))
                })
                .collect();
            for (n, request) in requests {
                assert_eq!(request.await.unwrap(), format!("POST /{n} HTTP/1.1\n[{n}]"));
            }
        }
    });
}

/// The example of `README.md`, with a server of our own.
#[test]
fn a_runtime_of_snap_drives_it_without_the_name_of_tokio() -> Result<(), Box<dyn std::error::Error>> {
    let url = server();
    let runtime = SnapRuntime::new(&RuntimeConfig::default())?;
    let body = runtime.block_on(async {
        let response = client().get(&url).send().await?;
        response.error_for_status()?.text().await
    })?;
    assert_eq!(body, "GET / HTTP/1.1\n");
    Ok(())
}

#[test]
fn a_file_is_sent_as_a_body_and_as_a_part() {
    let url = server();
    let (path, bytes) = file("body");
    Runtime::new().unwrap().block_on(async {
        let body = Body::from(tokio::fs::File::open(&path).await.unwrap());
        let answer = client().put(&url).body(body).send().await.unwrap().bytes().await.unwrap();
        assert!(answer.ends_with(&bytes) && answer.starts_with(b"PUT / HTTP/1.1\n"));
        let form = multipart::Form::new().file("part", &path).await.unwrap();
        let answer = client().post(&url).multipart(form).send().await.unwrap().bytes().await.unwrap();
        assert!(answer.windows(1000).any(|part| part == &bytes[..1000]) && answer.len() > bytes.len());
    });
    std::fs::remove_file(path).unwrap();
}

#[test]
fn a_blocking_client_answers_too() {
    let url = server();
    let client = reqwest::blocking::Client::builder().no_proxy().timeout(LIMIT).build().unwrap();
    assert_eq!(client.get(format!("{url}/blocking")).send().unwrap().text().unwrap(), "GET /blocking HTTP/1.1\n");
}

#[test]
fn a_closed_port_and_a_silent_server_are_errors() {
    let url = server();
    let closed = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap().local_addr().unwrap();
    Runtime::new().unwrap().block_on(async {
        let error = client().get(format!("http://{closed}")).send().await.unwrap_err();
        assert!(error.is_connect(), "{error:?}");
        let error = client().get(format!("{url}/slow")).timeout(Duration::from_millis(50)).send().await.unwrap_err();
        assert!(error.is_timeout(), "{error:?}");
    });
}

#[cfg(unix)]
#[test]
fn a_unix_socket_carries_a_request() {
    let path = std::env::temp_dir().join(format!("snap-reqwest-{}.sock", std::process::id()));
    let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
    std::thread::spawn(move || serve(listener.accept().unwrap().0));
    Runtime::new().unwrap().block_on(async {
        let client = Client::builder().unix_socket(path.clone()).timeout(LIMIT).build().unwrap();
        assert_eq!(client.get("http://any/unix").send().await.unwrap().text().await.unwrap(), "GET /unix HTTP/1.1\n");
    });
    std::fs::remove_file(path).unwrap();
}
