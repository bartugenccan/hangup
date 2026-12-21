use std::{
    io::{self, BufRead, BufReader, ErrorKind, Write},
    net::TcpListener,
    process,
};

fn main() {
    let port: u16 = std::env::args()
        .nth(1)
        .expect("Port argümanı verilmedi")
        .parse()
        .expect("Geçerli bir u16 girilmedi");
    let tokens = parse_tokens_flag();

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
        let path = line.split_whitespace().nth(1).unwrap_or("").to_string();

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

        println!("{peer} path: {path}");
        let mut w = std::io::BufWriter::new(&stream);

        if let Err(e) = respond(&mut w, &path, tokens) {
            eprintln!("{peer} write error: {e}");
        }
    }
}

fn write_chunk(w: &mut impl Write, data: &[u8]) -> io::Result<()> {
    let mut chunk = format!("{:x}\r\n", data.len()).into_bytes();
    chunk.extend_from_slice(data);
    chunk.extend_from_slice(b"\r\n");
    w.write_all(&chunk)
}

fn respond(w: &mut impl Write, path: &str, n_tokens: usize) -> io::Result<()> {
    let mut generated_tokens = 0;
    let mut written_tokens = 0;
    let tokens = ["Hel", "lo", " wor", "ld", "!"];

    if path == "/stream" {
        w.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")?;
        for token in tokens.iter().cycle().take(n_tokens) {
            generated_tokens += 1;
            let formatted_token = format!("data: {token}\n\n");
            write_chunk(w, formatted_token.as_bytes())?;
            match w.flush() {
                Ok(()) => written_tokens += 1,
                Err(e) => match e.kind() {
                    ErrorKind::BrokenPipe | ErrorKind::ConnectionReset => {
                        eprintln!(
                            "client gone: generated={generated_tokens} written={written_tokens}"
                        );
                        return Ok(());
                    }
                    _ => return Err(e),
                },
            }
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
        write_chunk(w, b"data: [DONE]\n\n")?;
        write_chunk(w, b"")?;
    } else {
        w.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")?;
        write_chunk(w, b"hello")?;
        write_chunk(w, b"")?;
    }

    w.flush()?; // Kalan son parçaları (veya else bloğunu) hataları yakalayarak gönder (1 kez)
    Ok(())
}

/// `--tokens N`: /stream'in göndereceği token sayısı (varsayılan 5).
/// Port birinci argümandır; bayrak ondan sonra gelir: `upstream 9000 --tokens 20`.
fn parse_tokens_flag() -> usize {
    let args: Vec<String> = std::env::args().skip(2).collect();
    match args.as_slice() {
        [] => 5,
        [flag, n] if flag == "--tokens" => match n.parse::<usize>() {
            Ok(n) if n > 0 => n,
            _ => {
                eprintln!("--tokens pozitif bir tam sayı olmalı, gelen: {n:?}");
                process::exit(2)
            }
        },
        _ => {
            eprintln!("kullanım: upstream <port> [--tokens N]");
            process::exit(2)
        }
    }
}
