//! Shared helpers for the integration tests.
#![allow(dead_code)]

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    process::{Child, ChildStdout, Command, Stdio},
    thread,
    time::Duration,
};

/// Kills and waits for the child process when the test ends, even if it panics.
pub struct ChildGuard(pub Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The same tests run against both servers: `tests/async_impl.rs` includes the other test files and
/// is compiled under its own crate name; if that name is `async_impl`, the async server is started.
pub const IMPL: &str = if is_async() { "async" } else { "sync" };

pub const fn is_async() -> bool {
    matches!(env!("CARGO_CRATE_NAME").as_bytes(), b"async_impl")
}

/// An upstream running on port 0.
/// `_stdout` is kept on purpose: if the read end of the pipe closes, the server's next
/// `println!` gets EPIPE and panics.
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
        .expect("could not start the upstream binary");
    let mut guard = ChildGuard(child);
    let mut stdout = BufReader::new(guard.0.stdout.take().expect("could not take the stdout pipe"));

    let mut line = String::new();
    stdout
        .read_line(&mut line)
        .expect("could not read the listening line");
    let addr = line
        .trim()
        .strip_prefix("listening on ")
        .unwrap_or_else(|| panic!("expected 'listening on <addr>', got: {line:?}"))
        .to_string();

    Server { addr, _stdout: stdout, _guard: guard }
}

/// Sends the request in the given parts, pausing between them; returns the whole response.
pub fn request(addr: &str, parts: &[&str]) -> Vec<u8> {
    let mut stream = TcpStream::connect(addr).expect("could not connect to the server");
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("could not set the read timeout");

    for (i, part) in parts.iter().enumerate() {
        if i > 0 {
            thread::sleep(Duration::from_millis(50));
        }
        stream.write_all(part.as_bytes()).expect("could not write the request");
    }

    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .expect("could not read the response (timeout?)");
    response
}

/// Splits the response into (status line, headers, body).
pub fn split_response(raw: &[u8]) -> (String, Vec<(String, String)>, Vec<u8>) {
    let end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("end of headers (\\r\\n\\r\\n) not found");
    let head = std::str::from_utf8(&raw[..end]).expect("headers are not UTF-8");
    let body = raw[end + 4..].to_vec();

    let mut lines = head.split("\r\n");
    let status = lines.next().unwrap_or("").to_string();
    let headers = lines
        .map(|l| {
            let (name, value) = l
                .split_once(':')
                .unwrap_or_else(|| panic!("invalid header line: {l:?}"));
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

/// Decodes a chunked body (RFC 9112 §7.1). Does not depend on where chunks are split.
pub fn decode_chunked(mut buf: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let eol = buf
            .windows(2)
            .position(|w| w == b"\r\n")
            .expect("chunk size line did not end");
        let size_line = std::str::from_utf8(&buf[..eol]).expect("chunk size is not UTF-8");
        let size_hex = size_line.split(';').next().unwrap().trim(); // ignore chunk extensions
        let size = usize::from_str_radix(size_hex, 16)
            .unwrap_or_else(|_| panic!("invalid chunk size: {size_line:?}"));
        buf = &buf[eol + 2..];

        if size == 0 {
            return out; // last chunk; trailers do not matter here
        }
        assert!(buf.len() >= size + 2, "chunk data is incomplete");
        out.extend_from_slice(&buf[..size]);
        assert_eq!(&buf[size..size + 2], b"\r\n", "chunk data did not end with \\r\\n");
        buf = &buf[size + 2..];
    }
}

/// Like `decode_chunked`, but also returns each decoded byte's position in the raw body,
/// so a test can find which network read delivered the last byte of an event.
pub fn decode_chunked_with_offsets(mut buf: &[u8]) -> (Vec<u8>, Vec<usize>) {
    let total = buf.len();
    let mut out = Vec::new();
    let mut offsets = Vec::new();
    loop {
        let eol = buf
            .windows(2)
            .position(|w| w == b"\r\n")
            .expect("chunk size line did not end");
        let size_line = std::str::from_utf8(&buf[..eol]).expect("chunk size is not UTF-8");
        let size_hex = size_line.split(';').next().unwrap().trim();
        let size = usize::from_str_radix(size_hex, 16)
            .unwrap_or_else(|_| panic!("invalid chunk size: {size_line:?}"));
        buf = &buf[eol + 2..];
        if size == 0 {
            return (out, offsets);
        }
        assert!(buf.len() >= size + 2, "chunk data is incomplete");
        let base = total - buf.len();
        out.extend_from_slice(&buf[..size]);
        offsets.extend(base..base + size);
        assert_eq!(&buf[size..size + 2], b"\r\n", "chunk data did not end with \\r\\n");
        buf = &buf[size + 2..];
    }
}

/// One SSE event: the joined `data` field and the position of the last byte of the blank line ending it.
#[derive(Debug)]
pub struct SseEvent {
    pub data: String,
    pub end: usize,
}

/// A subset of the WHATWG HTML "event stream interpretation" that is enough for these tests:
/// lines end with `\n` or `\r\n`; a blank line dispatches the event; one leading space of a `data:`
/// value is dropped; several `data` lines are joined with `\n`; a line starting with `:` is a comment.
/// A final event without a blank line is not dispatched.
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
        let line = std::str::from_utf8(line).expect("SSE line is not UTF-8");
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

/// An upstream with extra arguments whose stdout and stderr can be read.
/// A separate thread forwards stderr lines to a channel, so a test can wait with `recv_timeout`.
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
        .expect("could not start the upstream binary");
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
    stdout.read_line(&mut line).expect("could not read the listening line");
    let addr = line
        .trim()
        .strip_prefix("listening on ")
        .unwrap_or_else(|| panic!("expected 'listening on <addr>', got: {line:?}"))
        .to_string();

    ServerWithStderr { addr, stderr: rx, _stdout: stdout, _guard: guard }
}

impl ServerWithStderr {
    pub fn pid(&self) -> u32 {
        self._guard.0.id()
    }
}
