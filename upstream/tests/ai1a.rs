//! AI1a: dinle, gerçek adresi yaz, ilk bağlantıya `hello\n` gönder ve çık.

use std::{
    io::{BufRead, BufReader, Read},
    net::{TcpListener, TcpStream},
    process::{Child, Command, ExitStatus, Stdio},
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

impl ChildGuard {
    fn start(port: &str) -> Self {
        let child = Command::new(env!("CARGO_BIN_EXE_upstream"))
            .arg(port)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("upstream çalıştırılamadı");
        ChildGuard(child)
    }

    /// Sınırsız beklemez: program çıkmazsa test asılı kalmak yerine düşer.
    fn wait_for_exit(&mut self) -> ExitStatus {
        let start = Instant::now();
        loop {
            if let Some(status) = self.0.try_wait().expect("child process beklenemedi") {
                return status;
            }
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "upstream 5 saniye içinde çıkmadı"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }
}

#[test]
fn responds_with_hello_on_a_port_chosen_by_the_kernel() {
    let mut server = ChildGuard::start("0");
    let mut stdout = BufReader::new(server.0.stdout.take().unwrap());

    let mut line = String::new();
    stdout.read_line(&mut line).expect("ilk satır okunamadı");
    let addr = line
        .trim()
        .strip_prefix("listening on ")
        .unwrap_or_else(|| panic!("ilk satır 'listening on <adres>' olmalı, gelen: {line:?}"));
    assert!(
        !addr.ends_with(":0"),
        "gerçek port yazılmalı, gelen: {addr}"
    );

    let mut stream = TcpStream::connect(addr).expect("sunucuya bağlanılamadı");
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .expect("yanıt okunamadı ya da bağlantı kapanmadı");

    assert_eq!(response, "hello\n");
    assert!(server.wait_for_exit().success());
}

#[test]
fn exits_with_1_when_the_port_is_in_use() {
    let occupied = TcpListener::bind("127.0.0.1:0").expect("test portu açılamadı");
    let port = occupied.local_addr().unwrap().port().to_string();

    let mut server = ChildGuard::start(&port);
    let status = server.wait_for_exit();
    let mut stderr = String::new();
    server
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();

    assert_eq!(status.code(), Some(1), "stderr: {stderr}");
    assert!(
        stderr.contains("in use"),
        "stderr nedeni söylemiyor: {stderr}"
    );
}
