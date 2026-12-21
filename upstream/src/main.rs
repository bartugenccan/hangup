use std::{
    io::{BufRead, BufReader, Write},
    net::TcpListener,
    process,
};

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
    'conn: loop {
        let (mut stream, peer) = match listener.accept() {
            Ok(pair) => pair,
            Err(e) => {
                eprintln!("accept error: {e}");
                continue;
            }
        };
        println!("accepted connection from {peer}");

        let mut reader = BufReader::new(&stream);
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) => {
                eprintln!("{peer} hiçbir şey göndermeden kapattı");
                continue;
            }
            Ok(_) => println!("{peer} istek satırı: {line:?}"),
            Err(e) => {
                eprintln!("{peer} okuma hatası: {e}");
                continue;
            }
        }

        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) => {
                    eprintln!("connection lost {peer}");
                    continue 'conn;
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
                    continue 'conn;
                }
            }
        }

        let body = "hello";
        let response = format!(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
            body.len(),
            body
        );
        if let Err(e) = stream.write_all(response.as_bytes()) {
            eprintln!("{peer} write error: {e}")
        }
    }
}
