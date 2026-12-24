pub mod common;

use common::{decode_chunked, request, split_response, start_server_with_args, ServerWithStderr};
use std::{
    io::{Read, Write},
    net::TcpStream,
    thread,
    time::{Duration, Instant},
};

/// `/stats`'taki `active` alanını okur; alan sırasına ve boşluklara bağlı değildir.
pub fn active(server: &ServerWithStderr) -> u64 {
    let raw = request(&server.addr, &["GET /stats HTTP/1.1\r\nHost: x\r\n\r\n"]);
    let text = String::from_utf8(decode_chunked(&split_response(&raw).2)).unwrap();
    text.trim()
        .trim_start_matches('{')
        .trim_end_matches('}')
        .split(',')
        .filter_map(|p| p.split_once(':'))
        .find(|(k, _)| k.trim() == "\"active\"")
        .and_then(|(_, v)| v.trim().parse().ok())
        .unwrap_or_else(|| panic!("sayısal 'active' alanı yok: {text:?}"))
}

fn wait_active(server: &ServerWithStderr, want: u64, within: Duration) {
    let deadline = Instant::now() + within;
    loop {
        let got = active(server);
        if got == want {
            return;
        }
        assert!(Instant::now() < deadline, "active={got}, beklenen {want}");
        thread::sleep(Duration::from_millis(20));
    }
}

/// Bir akış açar ve ilk byte'lar gelene kadar bekler.
fn open_stream(server: &ServerWithStderr) -> TcpStream {
    let mut s = TcpStream::connect(&server.addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(b"GET /stream HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    assert!(s.read(&mut [0u8; 1024]).unwrap() > 0);
    s
}

#[test]
fn active_follows_completed_and_cut_streams() {
    let server = start_server_with_args(&["--tokens", "10"]); // akış yaklaşık 2 s
    assert_eq!(active(&server), 0);

    let mut open: Vec<_> = (0..4).map(|_| open_stream(&server)).collect();
    assert_eq!(active(&server), 4);

    drop(open.pop());
    drop(open.pop());
    wait_active(&server, 2, Duration::from_millis(1200)); // kalan ikisi hâlâ akıyor

    for mut s in open {
        s.read_to_end(&mut Vec::new()).unwrap();
    }
    wait_active(&server, 0, Duration::from_secs(1));
}
