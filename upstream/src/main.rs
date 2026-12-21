use std::{io::Write, net::TcpListener, process};

fn main() {
    let port: u16 = std::env::args()
        .nth(1)
        .expect("Port argümanı verilmedi")
        .parse()
        .expect("Geçerli bir u16 girilmedi");

    let listener = match TcpListener::bind(("127.0.0.1", port)) {
        Ok(l) => l,
        Err(e) => {
            eprintln!(" bind başarısız (port {port}: {e}");
            process::exit(1)
        }
    };
    let addr = listener.local_addr().unwrap();

    println!("listening on {addr}");

    let (mut stream, peer) = listener.accept().unwrap();
    println!("accepted connection from {peer}");

    stream.write_all(b"hello\n").unwrap();
}
