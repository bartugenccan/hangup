use std::io::Write;
use std::net::TcpListener;
use std::process;

fn main() {
    let port = match std::env::args().nth(1) {
        Some(p) => p,
        None => {
            eprintln!("port girilmedi");
            process::exit(2);
        }
    };
    let listen_address = format!("127.0.0.1:{port}");
    let listener = match TcpListener::bind(&listen_address) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("{listen_address} dinlenemedi: {e}");
            process::exit(1);
        }
    };
    let real_address = listener.local_addr().unwrap();
    println!("listening on {}", real_address);
    let (mut stream, address) = listener.accept().unwrap();
    println!("{address} bağlandı");
    stream.write_all(b"hello\n").unwrap();
}
