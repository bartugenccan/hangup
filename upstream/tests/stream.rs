mod common;

use common::{
    SseEvent, decode_chunked_with_offsets, header, parse_sse, split_response, start_server,
};
use std::{
    io::{ErrorKind, Read, Write},
    net::TcpStream,
    time::{Duration, Instant},
};

const TOKENS: [&str; 5] = ["Hel", "lo", " wor", "ld", "!"];
const DEADLINE: Duration = Duration::from_secs(5);

/// Yanıtı okurken her okumanın zamanını ve o ana kadar gelen toplam byte sayısını kaydeder.
/// Okumaların olaylarla hizalı olduğunu varsaymaz.
fn timed_request(addr: &str, req: &str) -> (Vec<u8>, Vec<(Instant, usize)>) {
    let mut stream = TcpStream::connect(addr).expect("sunucuya bağlanılamadı");
    stream.write_all(req.as_bytes()).expect("istek yazılamadı");

    let start = Instant::now();
    let mut raw = Vec::new();
    let mut reads = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        let left = DEADLINE
            .checked_sub(start.elapsed())
            .unwrap_or_else(|| panic!("akış {DEADLINE:?} içinde bitmedi"));
        stream.set_read_timeout(Some(left)).unwrap();
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                raw.extend_from_slice(&buf[..n]);
                reads.push((Instant::now(), raw.len()));
            }
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                panic!("akış {DEADLINE:?} içinde bitmedi; gelen: {:?}", String::from_utf8_lossy(&raw))
            }
            Err(e) => panic!("okuma hatası: {e}"),
        }
    }
    (raw, reads)
}

/// Ham yanıttaki `pos` byte'ının geldiği okumanın zamanı.
fn arrival(reads: &[(Instant, usize)], pos: usize) -> Instant {
    reads
        .iter()
        .find(|(_, len)| *len > pos)
        .expect("byte hiçbir okumada yok")
        .0
}

#[test]
fn sse_parser_is_independent_of_chunk_and_line_layout() {
    let data = |evs: Vec<SseEvent>| evs.into_iter().map(|e| e.data).collect::<Vec<_>>();
    assert_eq!(data(parse_sse(b"data: a\n\ndata: b\n\n")), ["a", "b"]);
    assert_eq!(data(parse_sse(b"data:a\r\n\r\n: yorum\n\ndata:  b\n\n")), ["a", " b"]);
    assert_eq!(data(parse_sse(b"data: x\ndata: y\n\n")), ["x\ny"]);
    assert_eq!(data(parse_sse(b"data: yarim\n")), Vec::<String>::new());

    // Aynı olaylar tek chunk'ta ya da olayın ortasından bölünmüş chunk'larda: sonuç aynı.
    let one = b"13\r\ndata: a\n\ndata: bc\n\n\r\n0\r\n\r\n";
    let split = b"3\r\ndat\r\nc\r\na: a\n\ndata: \r\n4\r\nbc\n\n\r\n0\r\n\r\n";
    for body in [&one[..], &split[..]] {
        let (decoded, offsets) = decode_chunked_with_offsets(body);
        assert_eq!(offsets.len(), decoded.len());
        assert_eq!(data(parse_sse(&decoded)), ["a", "bc"]);
    }
}

#[test]
fn stream_sends_tokens_as_sse_events_over_time() {
    let server = start_server();
    let (raw, reads) = timed_request(&server.addr, "GET /stream HTTP/1.1\r\nHost: x\r\n\r\n");

    let (status, headers, _) = split_response(&raw);
    assert_eq!(status, "HTTP/1.1 200 OK");
    let ct = header(&headers, "content-type").expect("Content-Type başlığı yok");
    assert!(
        ct.to_ascii_lowercase().starts_with("text/event-stream"),
        "Content-Type: {ct:?}"
    );
    let te = header(&headers, "transfer-encoding").expect("Transfer-Encoding başlığı yok");
    assert!(te.eq_ignore_ascii_case("chunked"), "Transfer-Encoding: {te:?}");

    let body_start = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
    let (decoded, offsets) = decode_chunked_with_offsets(&raw[body_start..]);
    let events = parse_sse(&decoded);

    let got: Vec<&str> = events.iter().map(|e| e.data.as_str()).collect();
    let mut want: Vec<&str> = TOKENS.to_vec();
    want.push("[DONE]");
    assert_eq!(got, want, "olaylar ya da sıraları yanlış");

    let times: Vec<Instant> = events
        .iter()
        .map(|e| arrival(&reads, body_start + offsets[e.end]))
        .collect();
    let spread = *times.last().unwrap() - times[0];
    assert!(
        spread >= Duration::from_millis(750),
        "ilk olaydan [DONE]'a {spread:?} geçti; olaylar zamana yayılmadan, toplu gelmiş"
    );
}

#[test]
fn other_paths_still_get_hello() {
    let server = start_server();
    for path in ["/", "/other"] {
        let raw = common::request(&server.addr, &[&format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n")]);
        let (status, headers, body) = split_response(&raw);
        assert_eq!(status, "HTTP/1.1 200 OK", "{path}");
        assert_eq!(common::decode_chunked(&body), b"hello", "{path}");
        assert!(
            header(&headers, "content-type").is_none_or(|ct| !ct.contains("event-stream")),
            "{path} event-stream dönmemeli"
        );
    }
}
