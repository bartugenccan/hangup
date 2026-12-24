mod common;

use common::{decode_chunked, header, request, split_response, start_server_with_args};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    net::TcpStream,
    sync::{Arc, Barrier},
    thread,
    time::{Duration, Instant},
};

const STREAM: &str = "GET /stream HTTP/1.1\r\nHost: x\r\n\r\n";

/// Değerleri negatif olmayan tam sayı olan düz bir JSON nesnesini ayrıştırır.
/// Alan sırasına ve boşluklara bağlı değildir; bunun dışındaki her biçimde `None` döner.
fn parse_flat_json(text: &str) -> Option<BTreeMap<String, u64>> {
    let inner = text.trim().strip_prefix('{')?.strip_suffix('}')?;
    let mut fields = BTreeMap::new();
    for pair in inner.split(',') {
        let (key, value) = pair.split_once(':')?;
        let key = key.trim().strip_prefix('"')?.strip_suffix('"')?;
        if fields.insert(key.to_string(), value.trim().parse().ok()?).is_some() {
            return None;
        }
    }
    Some(fields)
}

/// `/stats`'ı okur; (connections, gone, generated) döndürür.
fn stats(addr: &str) -> (u64, u64, u64) {
    let raw = request(addr, &["GET /stats HTTP/1.1\r\nHost: x\r\n\r\n"]);
    let (status, headers, body) = split_response(&raw);
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert_eq!(header(&headers, "content-type"), Some("application/json"));
    let text = String::from_utf8(decode_chunked(&body)).expect("gövde UTF-8 değil");
    let f = parse_flat_json(&text).unwrap_or_else(|| panic!("beklenen JSON değil: {text:?}"));
    let get = |k: &str| *f.get(k).unwrap_or_else(|| panic!("{k} alanı yok: {text:?}"));
    (get("connections"), get("gone"), get("generated"))
}

/// `gone` beklenen değere ulaşana ya da süre dolana kadar `/stats`'ı yoklar; son değeri döndürür.
fn stats_when_gone(addr: &str, gone: u64, within: Duration) -> (u64, u64, u64) {
    let deadline = Instant::now() + within;
    loop {
        let s = stats(addr);
        if s.1 >= gone || Instant::now() >= deadline {
            return s;
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn open_stream(addr: &str) -> TcpStream {
    let mut s = TcpStream::connect(addr).expect("bağlanılamadı");
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s.write_all(STREAM.as_bytes()).unwrap();
    s
}

fn read_to_end(mut s: TcpStream) -> Vec<u8> {
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).expect("akış okunamadı");
    raw
}

#[test]
fn json_parser_ignores_order_and_whitespace() {
    let a = parse_flat_json(r#"{"connections":1,"gone":0,"generated":6}"#).unwrap();
    let b = parse_flat_json("{ \"generated\" : 6,\n \"gone\":0, \"connections\": 1 }").unwrap();
    assert_eq!(a, b);
    assert!(parse_flat_json("connections=1 gone=0").is_none());
}

#[test]
fn counts_completed_and_cut_streams() {
    let server = start_server_with_args(&["--tokens", "10"]);
    let clients: Vec<_> = (0..10)
        .map(|i| {
            let addr = server.addr.clone();
            thread::spawn(move || {
                let mut s = open_stream(&addr);
                if i % 2 == 0 {
                    assert!(read_to_end(s).ends_with(b"0\r\n\r\n"), "akış tamamlanmadı");
                } else {
                    let mut buf = [0u8; 1024];
                    assert!(s.read(&mut buf).unwrap() > 0); // sonra drop: yarıda kes
                }
            })
        })
        .collect();
    clients.into_iter().for_each(|c| c.join().unwrap());

    let (connections, gone, generated) = stats_when_gone(&server.addr, 5, Duration::from_secs(5));
    assert_eq!((connections, gone), (10, 5));
    assert!((50..100).contains(&generated), "generated={generated}: kopan akışlar durmamış");
}

#[test]
fn two_hundred_streams_lose_no_update() {
    let server = start_server_with_args(&["--tokens", "5"]);
    let barrier = Arc::new(Barrier::new(200));
    let clients: Vec<_> = (0..200)
        .map(|_| {
            let (addr, barrier) = (server.addr.clone(), Arc::clone(&barrier));
            thread::spawn(move || {
                barrier.wait();
                assert!(read_to_end(open_stream(&addr)).ends_with(b"0\r\n\r\n"));
            })
        })
        .collect();
    clients.into_iter().for_each(|c| c.join().unwrap());
    assert_eq!(stats(&server.addr), (200, 0, 1000));
}

#[test]
fn client_gone_while_writing_done_is_counted() {
    let server = start_server_with_args(&["--tokens", "1"]);
    let mut s = open_stream(&server.addr);
    let mut seen = Vec::new();
    let mut byte = [0u8; 1];
    while !seen.ends_with(b"data: ") {
        s.read_exact(&mut byte).expect("olay başlamadı");
        seen.push(byte[0]);
    }
    drop(s); // olayın kalanı okunmadan kapanır

    let (connections, gone, generated) = stats_when_gone(&server.addr, 1, Duration::from_secs(2));
    let mut log = Vec::new();
    while let Ok(line) = server.stderr.recv_timeout(Duration::from_millis(200)) {
        log.push(line);
    }
    assert_eq!((connections, gone, generated), (1, 1, 1), "stderr: {log:?}");
    let count = log.iter().filter(|l| l.starts_with("client gone: ")).count();
    assert_eq!(count, 1, "'client gone' tam bir kez yazılmalı; stderr: {log:?}");
}

#[test]
fn generation_stops_after_client_leaves() {
    // 50 token yaklaşık 10 s: akış kendiliğinden bitemez, sayı ancak üretim durursa sabit kalır.
    let server = start_server_with_args(&["--tokens", "50"]);
    let mut s = open_stream(&server.addr);
    let mut buf = [0u8; 1024];
    let mut events = 0;
    while events < 3 {
        let k = s.read(&mut buf).unwrap();
        assert!(k > 0);
        events += buf[..k].windows(2).filter(|w| w == b"\n\n").count();
    }
    drop(s);
    thread::sleep(Duration::from_secs(1));
    let after_1s = stats(&server.addr).2;
    thread::sleep(Duration::from_secs(1));
    assert_eq!(stats(&server.addr).2, after_1s, "istemci gittikten sonra üretim sürüyor");
}
