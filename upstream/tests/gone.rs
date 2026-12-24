mod common;

use common::{decode_chunked, request, split_response, start_server_with_args};
use std::{
    io::{Read, Write},
    net::TcpStream,
    sync::mpsc::Receiver,
    time::{Duration, Instant},
};

const TOKENS: usize = 20;

/// stderr'de `client gone: generated=G written=W` satırını süre sınırıyla bekler; (G, W) döndürür.
/// Async sürümde socket'e hyper yazar; written gözlenemez ve satırda bulunmaz (W = None).
fn wait_client_gone(stderr: &Receiver<String>, within: Duration) -> Option<(usize, Option<usize>)> {
    let deadline = Instant::now() + within;
    loop {
        let left = deadline.checked_duration_since(Instant::now())?;
        let line = stderr.recv_timeout(left).ok()?;
        if let Some(rest) = line.trim().strip_prefix("client gone: ") {
            return Some(parse_gone(rest).unwrap_or_else(|| panic!("satır biçimi bozuk: {line:?}")));
        }
    }
}

fn parse_gone(rest: &str) -> Option<(usize, Option<usize>)> {
    let mut g = None;
    let mut w = None;
    for part in rest.split_whitespace() {
        match part.split_once('=')? {
            ("generated", v) => g = v.parse().ok(),
            ("written", v) => w = v.parse().ok(),
            _ => {}
        }
    }
    Some((g?, w))
}

/// `/stream` ister, `n` SSE olayı gelene kadar okur ve okunan olay sayısını döndürerek bağlantıyı kapatır.
fn read_events_then_close(addr: &str, n: usize) -> usize {
    let mut s = TcpStream::connect(addr).expect("bağlanılamadı");
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(b"GET /stream HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    let mut raw = Vec::new();
    let mut buf = [0u8; 1024];
    // Olay sonu "\n\n"; HTTP başlığının "\r\n\r\n"'i ve chunk çerçevesi bu diziyi içermez.
    let events = |raw: &[u8]| raw.windows(2).filter(|w| w == b"\n\n").count();
    while events(&raw) < n {
        let k = s.read(&mut buf).expect("olay okunamadı (timeout?)");
        assert!(k > 0, "sunucu {n} olaydan önce kapattı");
        raw.extend_from_slice(&buf[..k]);
    }
    events(&raw)
    // s burada drop edilir: close()
}

#[test]
fn parse_gone_reads_both_counts() {
    assert_eq!(parse_gone("generated=7 written=6"), Some((7, Some(6))));
    assert_eq!(parse_gone("written=6 generated=7"), Some((7, Some(6))));
    assert_eq!(parse_gone("generated=7"), Some((7, None)));
    assert_eq!(parse_gone("written=6"), None);
}

#[test]
fn notices_client_gone_once_and_keeps_serving() {
    let server = start_server_with_args(&["--tokens", &TOKENS.to_string()]);
    let read = read_events_then_close(&server.addr, 2);

    let (g, w) = wait_client_gone(&server.stderr, Duration::from_secs(5))
        .expect("5 s içinde 'client gone' satırı gelmedi");
    assert_eq!(w.is_none(), common::is_async(), "written yalnız sync sürümde yazılmalı");
    let w = w.unwrap_or(g);
    assert!(w >= read, "written={w}, istemci {read} olay okudu: W okunandan küçük olamaz");
    assert!(w <= g, "written={w} > generated={g}");
    assert!(g < TOKENS, "generated={g}: sunucu {TOKENS} token'ın hepsini üretmiş, durmamış");

    // Sunucu ayakta ve sonraki isteğe hizmet ediyor.
    let raw = request(&server.addr, &["GET / HTTP/1.1\r\nHost: x\r\n\r\n"]);
    let (status, _, body) = split_response(&raw);
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert_eq!(decode_chunked(&body), b"hello");

    // Tam bir kez: ikinci bir 'client gone' satırı gelmemeli.
    assert_eq!(
        wait_client_gone(&server.stderr, Duration::from_millis(500)),
        None,
        "'client gone' birden fazla kez basıldı"
    );
}

#[test]
fn full_stream_does_not_log_client_gone() {
    let server = start_server_with_args(&["--tokens", "3"]);
    let raw = request(&server.addr, &["GET /stream HTTP/1.1\r\nHost: x\r\n\r\n"]);
    assert!(raw.ends_with(b"0\r\n\r\n"), "akış son chunk'la bitmedi");
    assert_eq!(
        wait_client_gone(&server.stderr, Duration::from_millis(500)),
        None,
        "istemci gitmediği hâlde 'client gone' basıldı"
    );
}
