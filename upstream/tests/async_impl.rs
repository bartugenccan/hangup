//! Bütün test paketini async sürümde koşar (bkz. `common::IMPL`).

#[path = "active.rs"]
mod active;
#[path = "concurrent.rs"]
mod concurrent;
#[path = "gone.rs"]
mod gone;
#[path = "hello.rs"]
mod hello;
#[path = "stats.rs"]
mod stats;
#[path = "stream.rs"]
mod stream;

/// Yalnız async sürümün sözü: bağlantı sayısı thread sayısını büyütmez.
#[test]
fn thousand_streams_use_few_threads() {
    use active::common::start_server_with_args;
    use std::{io::Write, net::TcpStream, thread, time::{Duration, Instant}};

    let server = start_server_with_args(&["--tokens", "100"]);
    let clients: Vec<_> = (0..1000)
        .map(|_| {
            let mut s = TcpStream::connect(&server.addr).expect("bağlanılamadı");
            s.write_all(b"GET /stream HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
            s
        })
        .collect();

    let deadline = Instant::now() + Duration::from_secs(10);
    while active::active(&server) != 1000 {
        assert!(Instant::now() < deadline, "1000 akış açılmadı");
        thread::sleep(Duration::from_millis(50));
    }
    let status = std::fs::read_to_string(format!("/proc/{}/status", server.pid())).unwrap();
    let threads: usize = status
        .lines()
        .find_map(|l| l.strip_prefix("Threads:"))
        .and_then(|v| v.trim().parse().ok())
        .expect("Threads satırı yok");
    assert!(threads < 64, "1000 akışta {threads} thread");
    drop(clients);
}
