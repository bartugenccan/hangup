//! Entegrasyon testlerinin ortak yardımcıları.
#![allow(dead_code)]

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    process::{Child, ChildStdout, Command, Stdio},
    thread,
    time::Duration,
};

/// Test bitince (panic etse bile) child process'i öldürür ve bekler.
pub struct ChildGuard(pub Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Aynı testler iki sunucuda da koşar: `tests/async_impl.rs` diğer test dosyalarını içine alır ve
/// kendi crate adıyla derlenir; ad `async_impl` ise sunucu async sürümle başlar.
pub const IMPL: &str = if is_async() { "async" } else { "sync" };

pub const fn is_async() -> bool {
    matches!(env!("CARGO_CRATE_NAME").as_bytes(), b"async_impl")
}

/// Port 0'da çalışan bir upstream.
/// `_stdout` bilerek tutulur: pipe'ın okuma ucu kapanırsa sunucunun sonraki
/// `println!`'ı EPIPE alır ve panic eder.
pub struct Server {
    pub addr: String,
    _stdout: BufReader<ChildStdout>,
    _guard: ChildGuard,
}

pub fn start_server() -> Server {
    let child = Command::new(env!("CARGO_BIN_EXE_upstream"))
        .args(["0", "--impl", IMPL])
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
pub fn request(addr: &str, parts: &[&str]) -> Vec<u8> {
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
pub fn split_response(raw: &[u8]) -> (String, Vec<(String, String)>, Vec<u8>) {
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

pub fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(n, _)| n.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

/// RFC 9112 §7.1 chunked gövdeyi çözer. Chunk sınırlarına bağlı değildir.
pub fn decode_chunked(mut buf: &[u8]) -> Vec<u8> {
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

/// `decode_chunked` gibi, ama çözülen her byte'ın ham gövdedeki konumunu da döndürür.
/// Böylece bir olayın bittiği byte'ın ağdan hangi okumada geldiği bulunabilir.
pub fn decode_chunked_with_offsets(mut buf: &[u8]) -> (Vec<u8>, Vec<usize>) {
    let total = buf.len();
    let mut out = Vec::new();
    let mut offsets = Vec::new();
    loop {
        let eol = buf
            .windows(2)
            .position(|w| w == b"\r\n")
            .expect("chunk uzunluk satırı bitmedi");
        let size_line = std::str::from_utf8(&buf[..eol]).expect("chunk uzunluğu UTF-8 değil");
        let size_hex = size_line.split(';').next().unwrap().trim();
        let size = usize::from_str_radix(size_hex, 16)
            .unwrap_or_else(|_| panic!("geçersiz chunk uzunluğu: {size_line:?}"));
        buf = &buf[eol + 2..];
        if size == 0 {
            return (out, offsets);
        }
        assert!(buf.len() >= size + 2, "chunk verisi eksik");
        let base = total - buf.len();
        out.extend_from_slice(&buf[..size]);
        offsets.extend(base..base + size);
        assert_eq!(&buf[size..size + 2], b"\r\n", "chunk verisi \\r\\n ile bitmedi");
        buf = &buf[size + 2..];
    }
}

/// Bir SSE olayı: birleştirilmiş `data` alanı ve olayı bitiren boş satırın son byte'ının konumu.
#[derive(Debug)]
pub struct SseEvent {
    pub data: String,
    pub end: usize,
}

/// WHATWG HTML "event stream interpretation"ın test için yeterli alt kümesi:
/// satırlar `\n` ya da `\r\n` ile biter; boş satır olayı teslim eder; `data:` değerinin başındaki
/// tek boşluk atılır; birden çok `data` satırı `\n` ile birleşir; `:` ile başlayan satır yorumdur.
/// Sonda boş satırla bitmeyen olay teslim edilmez.
pub fn parse_sse(body: &[u8]) -> Vec<SseEvent> {
    let mut events = Vec::new();
    let mut data: Option<String> = None;
    let mut pos = 0;
    while let Some(nl) = body[pos..].iter().position(|&b| b == b'\n') {
        let mut line = &body[pos..pos + nl];
        let line_end = pos + nl;
        pos = line_end + 1;
        if line.last() == Some(&b'\r') {
            line = &line[..line.len() - 1];
        }
        let line = std::str::from_utf8(line).expect("SSE satırı UTF-8 değil");
        if line.is_empty() {
            if let Some(d) = data.take() {
                events.push(SseEvent { data: d, end: line_end });
            }
            continue;
        }
        if line.starts_with(':') {
            continue;
        }
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        if field == "data" {
            match &mut data {
                Some(d) => {
                    d.push('\n');
                    d.push_str(value);
                }
                None => data = Some(value.to_string()),
            }
        }
    }
    events
}

/// stdout'u ve stderr'i okunabilen, ek argümanlı bir upstream.
/// stderr satırları ayrı bir thread'de okunup kanala aktarılır; test `recv_timeout` ile süre sınırlı bekler.
pub struct ServerWithStderr {
    pub addr: String,
    pub stderr: std::sync::mpsc::Receiver<String>,
    _stdout: BufReader<ChildStdout>,
    _guard: ChildGuard,
}

pub fn start_server_with_args(extra: &[&str]) -> ServerWithStderr {
    let child = Command::new(env!("CARGO_BIN_EXE_upstream"))
        .args(["0", "--impl", IMPL])
        .args(extra)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("upstream binary çalıştırılamadı");
    let mut guard = ChildGuard(child);
    let mut stdout = BufReader::new(guard.0.stdout.take().unwrap());
    let stderr = BufReader::new(guard.0.stderr.take().unwrap());

    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        for line in stderr.lines() {
            let Ok(line) = line else { break };
            if tx.send(line).is_err() {
                break;
            }
        }
    });

    let mut line = String::new();
    stdout.read_line(&mut line).expect("listening satırı okunamadı");
    let addr = line
        .trim()
        .strip_prefix("listening on ")
        .unwrap_or_else(|| panic!("beklenen 'listening on <addr>', gelen: {line:?}"))
        .to_string();

    ServerWithStderr { addr, stderr: rx, _stdout: stdout, _guard: guard }
}

impl ServerWithStderr {
    pub fn pid(&self) -> u32 {
        self._guard.0.id()
    }
}
