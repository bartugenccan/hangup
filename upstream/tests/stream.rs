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

/// Records the time of every read and the total number of bytes received so far.
/// Does not assume that reads line up with events.
fn timed_request(addr: &str, req: &str) -> (Vec<u8>, Vec<(Instant, usize)>) {
    let mut stream = TcpStream::connect(addr).expect("could not connect to the server");
    stream.write_all(req.as_bytes()).expect("could not write the request");

    let start = Instant::now();
    let mut raw = Vec::new();
    let mut reads = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        let left = DEADLINE
            .checked_sub(start.elapsed())
            .unwrap_or_else(|| panic!("stream did not end within {DEADLINE:?}"));
        stream.set_read_timeout(Some(left)).unwrap();
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                raw.extend_from_slice(&buf[..n]);
                reads.push((Instant::now(), raw.len()));
            }
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                panic!("stream did not end within {DEADLINE:?}; got: {:?}", String::from_utf8_lossy(&raw))
            }
            Err(e) => panic!("read error: {e}"),
        }
    }
    (raw, reads)
}

/// The time of the read that delivered byte `pos` of the raw response.
fn arrival(reads: &[(Instant, usize)], pos: usize) -> Instant {
    reads
        .iter()
        .find(|(_, len)| *len > pos)
        .expect("byte is not in any read")
        .0
}

#[test]
fn sse_parser_is_independent_of_chunk_and_line_layout() {
    let data = |evs: Vec<SseEvent>| evs.into_iter().map(|e| e.data).collect::<Vec<_>>();
    assert_eq!(data(parse_sse(b"data: a\n\ndata: b\n\n")), ["a", "b"]);
    assert_eq!(data(parse_sse(b"data:a\r\n\r\n: comment\n\ndata:  b\n\n")), ["a", " b"]);
    assert_eq!(data(parse_sse(b"data: x\ndata: y\n\n")), ["x\ny"]);
    assert_eq!(data(parse_sse(b"data: unfinished\n")), Vec::<String>::new());

    // Same events in one chunk or in chunks split mid-event: same result.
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
    let ct = header(&headers, "content-type").expect("no Content-Type header");
    assert!(
        ct.to_ascii_lowercase().starts_with("text/event-stream"),
        "Content-Type: {ct:?}"
    );
    let te = header(&headers, "transfer-encoding").expect("no Transfer-Encoding header");
    assert!(te.eq_ignore_ascii_case("chunked"), "Transfer-Encoding: {te:?}");

    let body_start = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
    let (decoded, offsets) = decode_chunked_with_offsets(&raw[body_start..]);
    let events = parse_sse(&decoded);

    let got: Vec<&str> = events.iter().map(|e| e.data.as_str()).collect();
    let mut want: Vec<&str> = TOKENS.to_vec();
    want.push("[DONE]");
    assert_eq!(got, want, "wrong events or wrong order");

    let times: Vec<Instant> = events
        .iter()
        .map(|e| arrival(&reads, body_start + offsets[e.end]))
        .collect();
    let spread = *times.last().unwrap() - times[0];
    assert!(
        spread >= Duration::from_millis(750),
        "only {spread:?} between the first event and [DONE]; the events arrived all at once"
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
            "{path} must not return an event stream"
        );
    }
}
