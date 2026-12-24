mod async_server;

use std::{
    io::{self, BufRead, BufReader, ErrorKind, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    process,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread,
};

struct Stats {
    connections: AtomicU64,
    generated: AtomicU64,
    gone: AtomicU64,
    active: AtomicU64,
}

impl Stats {
    fn to_json(&self) -> String {
        let (c, g, ge, a) = (
            self.connections.load(Ordering::Relaxed),
            self.gone.load(Ordering::Relaxed),
            self.generated.load(Ordering::Relaxed),
            self.active.load(Ordering::Relaxed),
        );
        format!(r#"{{"connections":{c},"gone":{g},"generated":{ge},"active":{a}}}"#)
    }
}

struct ActiveGuard<'a>(&'a Stats);

impl<'a> ActiveGuard<'a> {
    fn new(stats: &'a Stats) -> Self {
        stats.active.fetch_add(1, Ordering::Relaxed);
        Self(stats)
    }
}

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::Relaxed);
    }
}

fn main() {
    let port: u16 = std::env::args()
        .nth(1)
        .expect("Port argümanı verilmedi")
        .parse()
        .expect("Geçerli bir u16 girilmedi");
    let (tokens, use_async) = parse_flags();

    let stats = Arc::new(Stats {
        connections: AtomicU64::new(0),
        generated: AtomicU64::new(0),
        gone: AtomicU64::new(0),
        active: AtomicU64::new(0),
    });
    if use_async {
        return async_server::run(port, tokens, stats);
    }

    let listener = match TcpListener::bind(("127.0.0.1", port)) {
        Ok(l) => l,
        Err(e) => {
            eprintln!(" bind başarısız (port {port}: {e}");
            process::exit(1)
        }
    };
    let addr = listener.local_addr().unwrap();

    println!("listening on {addr}");

    loop {
        let (stream, peer) = match listener.accept() {
            Ok(pair) => pair,
            Err(e) => {
                eprintln!("accept error: {e}");
                continue;
            }
        };
        println!("accepted connection from {peer}");

        let s = Arc::clone(&stats);
        thread::spawn(move || handle(stream, peer, tokens, s));
    }
}

fn write_chunk(w: &mut impl Write, data: &[u8]) -> io::Result<()> {
    let mut chunk = format!("{:x}\r\n", data.len()).into_bytes();
    chunk.extend_from_slice(data);
    chunk.extend_from_slice(b"\r\n");
    w.write_all(&chunk)
}

fn respond(w: &mut impl Write, path: &str, n_tokens: usize, stats: &Stats) -> io::Result<()> {
    if path == "/stream" {
        let _guard = ActiveGuard::new(stats);
        let mut generated = 0;
        let mut written = 0;
        if let Err(e) = stream_tokens(w, n_tokens, stats, &mut generated, &mut written) {
            match e.kind() {
                ErrorKind::BrokenPipe | ErrorKind::ConnectionReset => {
                    stats.gone.fetch_add(1, Ordering::Relaxed);
                    eprintln!("client gone: generated={generated} written={written}");
                }
                _ => return Err(e),
            }
        }
        return Ok(());
    } else if path == "/stats" {
        let body = stats.to_json();
        w.write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n",
        )?;
        write_chunk(w, body.as_bytes())?;
        write_chunk(w, b"")?;
    } else {
        w.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")?;
        write_chunk(w, b"hello")?;
        write_chunk(w, b"")?;
    }

    w.flush()?; // Kalan son parçaları (veya else bloğunu) hataları yakalayarak gönder (1 kez)
    Ok(())
}

/// Port birinci argümandır; bayraklar ondan sonra, istenen sırada gelir.
/// `--tokens N`: /stream'in göndereceği token sayısı (varsayılan 5).
/// `--impl sync|async`: hangi sunucu çalışsın (varsayılan sync). Dönen `bool`: async mi?
fn parse_flags() -> (usize, bool) {
    let (mut tokens, mut use_async) = (5, false);
    let mut args = std::env::args().skip(2);
    while let Some(flag) = args.next() {
        let value = args.next().unwrap_or_default();
        match (flag.as_str(), value.as_str()) {
            ("--tokens", n) => match n.parse::<usize>() {
                Ok(n) if n > 0 => tokens = n,
                _ => {
                    eprintln!("--tokens pozitif bir tam sayı olmalı, gelen: {n:?}");
                    process::exit(2)
                }
            },
            ("--impl", "sync") => use_async = false,
            ("--impl", "async") => use_async = true,
            _ => {
                eprintln!("kullanım: upstream <port> [--tokens N] [--impl sync|async]");
                process::exit(2)
            }
        }
    }
    (tokens, use_async)
}

/// `/stream` akışını baştan sona yazar. Hataları ele almaz, `?` ile çağırana bırakır.
/// Sayaçlar çağıranındır: fonksiyon hatayla çıksa da değerleri kaybolmaz.
fn stream_tokens(
    w: &mut impl Write,
    n_tokens: usize,
    stats: &Stats,
    generated: &mut usize,
    written: &mut usize,
) -> io::Result<()> {
    let tokens = ["Hel", "lo", " wor", "ld", "!"];

    w.write_all(
        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n",
    )?;
    for token in tokens.iter().cycle().take(n_tokens) {
        stats.generated.fetch_add(1, Ordering::Relaxed);
        *generated += 1;
        write_chunk(w, format!("data: {token}\n\n").as_bytes())?;
        w.flush()?;
        *written += 1;
        thread::sleep(std::time::Duration::from_millis(200));
    }
    write_chunk(w, b"data: [DONE]\n\n")?;
    write_chunk(w, b"")?;
    w.flush()
}

fn handle(stream: TcpStream, peer: SocketAddr, tokens: usize, stats: Arc<Stats>) {
    let mut reader = BufReader::new(&stream);
    let mut line = String::new();

    match reader.read_line(&mut line) {
        Ok(0) => {
            eprintln!("{peer} hiçbir şey göndermeden kapattı");
            return;
        }
        Ok(_) => println!("{peer} istek satırı: {line:?}"),
        Err(e) => {
            eprintln!("{peer} okuma hatası: {e}");
            return;
        }
    }

    let path = line.split_whitespace().nth(1).unwrap_or("").to_string();

    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => {
                eprintln!("connection lost {peer}");
                return;
            }
            Ok(_) => {
                if line == "\r\n" {
                    break;
                } else {
                    print!("{line}");
                }
            }
            Err(e) => {
                eprintln!("{peer} read error: {e}");
                return;
            }
        }
    }

    println!("{peer} path: {path}");

    if path == "/stream" {
        stats.connections.fetch_add(1, Ordering::Relaxed);
    }

    let mut w = std::io::BufWriter::new(&stream);

    if let Err(e) = respond(&mut w, &path, tokens, &stats) {
        eprintln!("{peer} write error: {e}");
    }
}
