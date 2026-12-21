mod common;

use common::{ChildGuard, decode_chunked, header, request, split_response, start_server};
use std::{
    io::Read,
    net::TcpListener,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

fn assert_chunked_hello(raw: &[u8]) {
    let (status, headers, body) = split_response(raw);
    assert_eq!(status, "HTTP/1.1 200 OK");
    let te = header(&headers, "transfer-encoding").expect("Transfer-Encoding başlığı yok");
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
    // Başlığın ortasından bölünmüş istek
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
fn exits_with_error_when_port_is_in_use() {
    let occupied = TcpListener::bind(("127.0.0.1", 0)).expect("test portu açılamadı");
    let port = occupied.local_addr().unwrap().port();

    let child = Command::new(env!("CARGO_BIN_EXE_upstream"))
        .arg(port.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("upstream binary çalıştırılamadı");
    let mut guard = ChildGuard(child);

    // output() sınırsız bekler; bind yanlışlıkla başarılı olursa test asılı kalmasın.
    let start = Instant::now();
    let status = loop {
        if let Some(s) = guard.0.try_wait().expect("try_wait başarısız") {
            break s;
        }
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "upstream dolu portta çıkmadı (bind başarılı mı oldu?)"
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
    assert!(!stderr.contains("panicked"), "panic yerine kontrollü çıkış bekleniyordu: {stderr}");
    assert!(stderr.to_lowercase().contains("in use"), "stderr nedeni söylemiyor: {stderr}");
}
