use std::{
    io::{BufRead, BufReader, Read},
    net::{TcpListener, TcpStream},
    process::{Child, Command, Stdio},
    time::Duration,
};

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn responds_with_hello() {
    let child = Command::new(env!("CARGO_BIN_EXE_upstream"))
        .arg("0")
        .stdout(Stdio::piped())
        .spawn()
        .expect("upstream binary çalıştırılamadı");

    let mut guard = ChildGuard(child);
    let stdout = guard.0.stdout.take().expect("stdout pipe alınamadı");
    let mut reader = BufReader::new(stdout);

    let mut line = String::new();
    reader
        .read_line(&mut line)
        .expect("listening satırı okunamadı");

    let addr = line
        .trim()
        .strip_prefix("listening on ")
        .expect("beklenen 'listening on <addr>' formatı gelmedi");

    let mut stream = TcpStream::connect(addr).expect("sunucuya bağlanılamadı");

    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("read timeout ayarlanamadı");

    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .expect("yanıt okunamadı");

    let status = guard.0.wait().expect("child process beklenemedi");
    assert!(status.success());
    assert_eq!(response, "hello\n");
}

#[test]
fn exits_with_error_when_port_is_in_use() {
    let occupied = TcpListener::bind(("127.0.0.1", 0)).expect("test portu açılamadı");
    let port = occupied.local_addr().unwrap().port();

    let output = Command::new(env!("CARGO_BIN_EXE_upstream"))
        .arg(port.to_string())
        .output()
        .expect("upstream binary çalıştırılamadı");

    assert_eq!(output.status.code(), Some(1));
    assert!(!output.stderr.is_empty());
}
