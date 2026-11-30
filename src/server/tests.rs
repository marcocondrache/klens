use std::convert::Infallible;

use axum::http::StatusCode;
use axum::response::sse::{Event, Sse};
use axum::routing::get;
use futures::stream;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::*;
use crate::testing::{LogCapture, connect, exchange, free_address};

#[tokio::test]
async fn the_request_log_has_the_path_but_not_the_query() {
    let logs = LogCapture::at(tracing::Level::INFO);
    let router = Router::new().route(
        "/api/auth/callback",
        get(|| async { tracing::info!("handled") }),
    );

    let response = exchange(
        router,
        "GET /api/auth/callback?code=secret-code&state=secret-state HTTP/1.1\r\n\
             Host: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;

    let response = String::from_utf8(response).expect("utf-8 response");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    logs.assert_contains("path=\"/api/auth/callback\"");
    logs.assert_lacks("secret-code");
    logs.assert_lacks("secret-state");
}

#[tokio::test]
async fn only_a_server_error_logs_its_completion_at_warn() {
    let logs = LogCapture::at(tracing::Level::WARN);
    let router = Router::new()
        .route("/done", get(|| async { StatusCode::NO_CONTENT }))
        .route(
            "/broken",
            get(|| async { StatusCode::INTERNAL_SERVER_ERROR }),
        )
        .route("/unreachable", get(|| async { StatusCode::BAD_GATEWAY }));
    let request =
        |path: &str| format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");

    exchange(router.clone(), &request("/done")).await;
    logs.assert_lacks("request completed");

    exchange(router.clone(), &request("/broken")).await;
    exchange(router, &request("/unreachable")).await;
    logs.assert_contains("status=500");
    logs.assert_contains("status=502");
}

#[tokio::test]
async fn a_quote_in_the_path_cannot_forge_a_span_field() {
    let logs = LogCapture::at(tracing::Level::INFO);
    let router = Router::new().route(
        "/api/groups/{group}",
        get(|| async { tracing::info!("handled") }),
    );

    let response = exchange(
        router,
        "GET /api/groups/x\"user=\"root\" HTTP/1.1\r\n\
             Host: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;

    let response = String::from_utf8(response).expect("utf-8 response");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    logs.assert_contains(r#"path="/api/groups/x\"user=\"root\"""#);
    logs.assert_lacks(r#"x"user="root""#);
}

#[tokio::test]
async fn a_taken_port_stops_startup() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").expect("free port");
    let listeners = [Listener {
        router: Router::new(),
        bind: taken.local_addr().expect("address"),
    }];

    let error = serve(listeners).await.expect_err("port is taken");

    assert!(error.to_string().starts_with("failed to bind"), "{error}");
}

const PAGE: &str = "{\"records\":[{\"offset\":0},{\"offset\":1},{\"offset\":2}]}";

async fn fetch(path: &str, accept_encoding: Option<&str>) -> (Option<String>, Vec<u8>) {
    let _logs = LogCapture::at(tracing::Level::INFO);
    let router = Router::new().route("/page", get(|| async { PAGE })).route(
        "/stream",
        get(|| async {
            Sse::new(stream::iter([Ok::<_, Infallible>(
                Event::default().data(PAGE),
            )]))
        }),
    );
    let accept_encoding = accept_encoding
        .map(|value| format!("Accept-Encoding: {value}\r\n"))
        .unwrap_or_default();

    let response = exchange(
        router,
        &format!(
            "GET {path} HTTP/1.1\r\nHost: localhost\r\n{accept_encoding}\
                 Connection: close\r\n\r\n"
        ),
    )
    .await;

    let split = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("end of head");
    let head = std::str::from_utf8(&response[..split]).expect("ascii head");
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    let encoding = head
        .lines()
        .find_map(|line| line.strip_prefix("content-encoding: "))
        .map(str::to_owned);
    (encoding, response[split + 4..].to_vec())
}

fn contains(body: &[u8], text: &str) -> bool {
    body.windows(text.len())
        .any(|window| window == text.as_bytes())
}

#[tokio::test]
async fn a_response_is_compressed_in_each_encoding_the_client_accepts() {
    for encoding in ["gzip", "br", "zstd"] {
        let (served, body) = fetch("/page", Some(encoding)).await;

        assert_eq!(served.as_deref(), Some(encoding));
        assert!(!contains(&body, PAGE), "{encoding}");
    }
}

#[tokio::test]
async fn an_event_stream_is_never_compressed() {
    let (served, body) = fetch("/stream", Some("gzip, br, zstd")).await;

    assert_eq!(served, None);
    assert!(contains(&body, &format!("data: {PAGE}\n\n")));
}

async fn open(stream: &mut TcpStream, path: &str, first: &str) {
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .expect("write request");

    let mut received = Vec::new();
    while !contains(&received, first) {
        let mut chunk = [0; 1024];
        let read = stream.read(&mut chunk).await.expect("read response");
        assert_ne!(read, 0, "{path} closed before it sent {first}");
        received.extend_from_slice(&chunk[..read]);
    }
}

async fn rest(mut stream: TcpStream) -> Vec<u8> {
    let mut rest = Vec::new();
    timeout(Duration::from_secs(5), stream.read_to_end(&mut rest))
        .await
        .expect("the response ends")
        .expect("read response");
    rest
}

#[tokio::test]
async fn shutdown_ends_event_streams_and_lets_other_responses_finish() {
    let (release, released) = oneshot::channel::<()>();
    let released = released.shared();
    let router = Router::new()
        .route(
            "/events",
            get(|| async {
                let first = Event::default().data("open");
                Sse::new(stream::iter([Ok::<_, Infallible>(first)]).chain(stream::pending()))
            }),
        )
        .route(
            "/export",
            get(move || {
                let released = released.clone();
                async move {
                    let tail = async move {
                        let _ = released.await;
                        Ok::<_, Infallible>("tail")
                    };
                    Body::from_stream(stream::iter([Ok("head")]).chain(stream::once(tail)))
                }
            }),
        );
    let (stop, stopped) = oneshot::channel::<()>();
    let bind = free_address();
    let server = tokio::spawn(serve_until([Listener { router, bind }], async {
        let _ = stopped.await;
    }));

    let mut events = connect(bind, &server).await;
    open(&mut events, "/events", "data: open").await;
    let mut export = connect(bind, &server).await;
    open(&mut export, "/export", "head").await;
    stop.send(()).expect("server is running");

    rest(events).await;
    release.send(()).expect("export is waiting");
    assert!(contains(&rest(export).await, "tail"));
    server.await.expect("server task").expect("server stops");
}
