mod common;

use common::{decode_chunked, request, split_response, start_server_with_args};
use std::{
    io::{Read, Write},
    net::{Shutdown, TcpStream},
    time::{Duration, Instant},
};

/// `sent`'i gönderir, yazma yönünü kapatır (sunucu EOF görür) ve sunucunun cevabını sonuna kadar okur.
/// Okuma yönü açık kalır: sunucu yarım isteğe cevap yazarsa burada görünür.
fn send_then_eof(addr: &str, sent: &[u8]) -> Vec<u8> {
    let mut s = TcpStream::connect(addr).expect("bağlanılamadı");
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(sent).unwrap();
    s.shutdown(Shutdown::Write).unwrap();
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).expect("sunucu bağlantıyı kapatmadı");
    raw
}

#[test]
fn incomplete_request_gets_no_response() {
    let server = start_server_with_args(&["--tokens", "3"]);
    let cases: [&[u8]; 3] = [
        b"",
        b"GET /stream HTTP/1.1\r\n",
        b"GET /stream HTTP/1.1\r\nHost: x\r\n",
    ];
    for sent in cases {
        let raw = send_then_eof(&server.addr, sent);
        assert!(
            raw.is_empty(),
            "yarım istek {:?} cevap aldı: {:?}",
            String::from_utf8_lossy(sent),
            String::from_utf8_lossy(&raw)
        );
    }
}

#[test]
fn other_client_is_served_while_stream_is_running() {
    let server = start_server_with_args(&["--tokens", "10"]); // yaklaşık 2 s sürer
    let mut streaming = TcpStream::connect(&server.addr).unwrap();
    streaming.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    streaming.write_all(b"GET /stream HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    let mut buf = [0u8; 1024];
    assert!(streaming.read(&mut buf).unwrap() > 0, "akış başlamadı");

    let start = Instant::now();
    let raw = request(&server.addr, &["GET / HTTP/1.1\r\nHost: x\r\n\r\n"]);
    let took = start.elapsed();
    let (_, _, body) = split_response(&raw);
    assert_eq!(decode_chunked(&body), b"hello");
    assert!(took < Duration::from_millis(500), "/ {took:?} bekledi; akışın bitmesini beklemiş");

    let mut rest = Vec::new();
    streaming.read_to_end(&mut rest).unwrap();
    assert!(rest.ends_with(b"0\r\n\r\n"), "akış tamamlanmadı");
}
