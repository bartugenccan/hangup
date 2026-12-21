use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    process::{Child, ChildStdout, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

/// Test bitince (panic etse bile) child process'i öldürür ve bekler.
struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Port 0'da çalışan bir upstream.
/// `_stdout` bilerek tutulur: pipe'ın okuma ucu kapanırsa sunucunun sonraki
/// `println!`'ı EPIPE alır ve panic eder.
struct Server {
    addr: String,
    _stdout: BufReader<ChildStdout>,
    _guard: ChildGuard,
}

fn start_server() -> Server {
    let child = Command::new(env!("CARGO_BIN_EXE_upstream"))
        .arg("0")
        .stdout(Stdio::piped())
        .spawn()
        .expect("upstream binary çalıştırılamadı");
    let mut guard = ChildGuard(child);
    let mut stdout = BufReader::new(guard.0.stdout.take().expect("stdout pipe alınamadı"));

    let mut line = String::new();
    stdout
        .read_line(&mut line)
        .expect("listening satırı okunamadı");
    let addr = line
        .trim()
        .strip_prefix("listening on ")
        .unwrap_or_else(|| panic!("beklenen 'listening on <addr>', gelen: {line:?}"))
        .to_string();

    Server { addr, _stdout: stdout, _guard: guard }
}

/// İsteği verilen parçalar hâlinde, aralarda bekleyerek gönderir; yanıtın tamamını döndürür.
fn request(addr: &str, parts: &[&str]) -> Vec<u8> {
    let mut stream = TcpStream::connect(addr).expect("sunucuya bağlanılamadı");
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("read timeout ayarlanamadı");

    for (i, part) in parts.iter().enumerate() {
        if i > 0 {
            thread::sleep(Duration::from_millis(50));
        }
        stream.write_all(part.as_bytes()).expect("istek yazılamadı");
    }

    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .expect("yanıt okunamadı (timeout?)");
    response
}

/// Yanıtı (durum satırı, başlıklar, gövde) olarak ayırır.
fn split_response(raw: &[u8]) -> (String, Vec<(String, String)>, Vec<u8>) {
    let end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("başlık sonu (\\r\\n\\r\\n) bulunamadı");
    let head = std::str::from_utf8(&raw[..end]).expect("başlıklar UTF-8 değil");
    let body = raw[end + 4..].to_vec();

    let mut lines = head.split("\r\n");
    let status = lines.next().unwrap_or("").to_string();
    let headers = lines
        .map(|l| {
            let (name, value) = l
                .split_once(':')
                .unwrap_or_else(|| panic!("geçersiz başlık satırı: {l:?}"));
            (name.trim().to_string(), value.trim().to_string())
        })
        .collect();
    (status, headers, body)
}

fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(n, _)| n.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

/// RFC 9112 §7.1 chunked gövdeyi çözer. Chunk sınırlarına bağlı değildir.
fn decode_chunked(mut buf: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let eol = buf
            .windows(2)
            .position(|w| w == b"\r\n")
            .expect("chunk uzunluk satırı bitmedi");
        let size_line = std::str::from_utf8(&buf[..eol]).expect("chunk uzunluğu UTF-8 değil");
        let size_hex = size_line.split(';').next().unwrap().trim(); // chunk extension'ları yok say
        let size = usize::from_str_radix(size_hex, 16)
            .unwrap_or_else(|_| panic!("geçersiz chunk uzunluğu: {size_line:?}"));
        buf = &buf[eol + 2..];

        if size == 0 {
            return out; // son chunk; trailer'lar bu testte önemsiz
        }
        assert!(buf.len() >= size + 2, "chunk verisi eksik");
        out.extend_from_slice(&buf[..size]);
        assert_eq!(&buf[size..size + 2], b"\r\n", "chunk verisi \\r\\n ile bitmedi");
        buf = &buf[size + 2..];
    }
}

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
