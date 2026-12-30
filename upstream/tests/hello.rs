mod common;

use common::{ChildGuard, decode_chunked, header, request, split_response, start_server};
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

fn assert_chunked_hello(raw: &[u8]) {
    let (status, headers, body) = split_response(raw);
    assert_eq!(status, "HTTP/1.1 200 OK");
    let te = header(&headers, "transfer-encoding").expect("missing Transfer-Encoding header");
    assert!(te.eq_ignore_ascii_case("chunked"), "Transfer-Encoding: {te:?}");
    assert_eq!(decode_chunked(&body), b"hello");
}

#[test]
fn decoder_ignores_chunk_boundaries() {
    assert_eq!(decode_chunked(b"5\r\nhello\r\n0\r\n\r\n"), b"hello");
    assert_eq!(decode_chunked(b"3\r\nhel\r\n2\r\nlo\r\n0\r\n\r\n"), b"hello");
    assert_eq!(decode_chunked(b"5;x=y\r\nhello\r\n0\r\n\r\n"), b"hello");
}

#[test]
fn responds_with_chunked_hello_to_split_request() {
    let server = start_server();
    // The request is split in the middle of a header
    let raw = request(&server.addr, &["GET / HTTP/1.1\r\nHo", "st: x\r\n\r\n"]);
    assert_chunked_hello(&raw);
}

#[test]
fn keeps_accepting_after_a_response() {
    let server = start_server();
    for _ in 0..3 {
        let raw = request(&server.addr, &["GET / HTTP/1.1\r\nHost: x\r\n\r\n"]);
        assert_chunked_hello(&raw);
    }
}

#[test]
fn survives_clients_that_leave_before_finishing_the_request() {
    let server = start_server();
    for partial in ["", "GET / HT"] {
        let mut client = TcpStream::connect(&server.addr).expect("failed to connect");
        client.write_all(partial.as_bytes()).unwrap();
        drop(client);

        let raw = request(&server.addr, &["GET / HTTP/1.1\r\nHost: x\r\n\r\n"]);
        assert_chunked_hello(&raw);
    }
}

#[test]
fn exits_with_error_when_port_is_in_use() {
    let occupied = TcpListener::bind(("127.0.0.1", 0)).expect("failed to open the test port");
    let port = occupied.local_addr().unwrap().port();

    let child = Command::new(env!("CARGO_BIN_EXE_upstream"))
        .arg(port.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("failed to start upstream");
    let mut guard = ChildGuard(child);

    // output() waits forever; if bind succeeds by mistake the test must not hang.
    let start = Instant::now();
    let status = loop {
        if let Some(s) = guard.0.try_wait().expect("try_wait failed") {
            break s;
        }
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "upstream did not exit on a busy port (did bind succeed?)"
        );
        thread::sleep(Duration::from_millis(10));
    };

    let mut stderr = String::new();
    guard
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();

    assert_eq!(status.code(), Some(1), "stderr: {stderr}");
    assert!(!stderr.contains("panicked"), "expected a clean exit, not a panic: {stderr}");
    assert!(stderr.to_lowercase().contains("in use"), "stderr does not give the reason: {stderr}");
}

#[test]
fn exits_with_2_when_the_port_is_not_a_number_up_to_65535() {
    // 80000 does not fit in a port; a value like "aaa" is not a number at all.
    for bad_port in ["aaa", "80000", "-5"] {
        let out = Command::new(env!("CARGO_BIN_EXE_upstream"))
            .arg(bad_port)
            .output()
            .expect("failed to start upstream");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "port {bad_port:?}, stderr: {stderr}");
        assert!(stderr.contains(bad_port), "stderr does not show the bad value: {stderr}");
    }
}
