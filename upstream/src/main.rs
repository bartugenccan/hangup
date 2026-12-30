use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::process;

fn main() {
    let port_arg = match std::env::args().nth(1) {
        Some(p) => p,
        None => {
            eprintln!("missing port");
            process::exit(2);
        }
    };
    let port = match port_arg.parse::<u16>() {
        Ok(p) => p,
        Err(e) => {
            eprintln!("port is not a number: {}, {}", port_arg, e);
            process::exit(2);
        }
    };
    let listen_address = format!("127.0.0.1:{port}");
    let listener = match TcpListener::bind(&listen_address) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("cannot listen on {listen_address}: {e}");
            process::exit(1);
        }
    };
    let real_address = listener.local_addr().unwrap();
    println!("listening on {}", real_address);
    loop {
        let (stream, address) = listener.accept().unwrap();
        println!("{address} connected");
        respond(stream);
    }
}

fn respond(mut stream: TcpStream) {
    let mut reader = BufReader::new(&stream);
    loop {
        let mut line = String::new();
        let count = reader.read_line(&mut line).unwrap();
        println!("{line:?}");
        if count == 0 {
            return;
        }
        if line == "\r\n" {
            break;
        }
    }
    stream.write_all(b"HTTP/1.1 200 OK\r\n").unwrap();
    stream.write_all(b"Transfer-Encoding: chunked\r\n").unwrap();
    stream.write_all(b"\r\n").unwrap();
    stream.write_all(b"5\r\nhello\r\n").unwrap();
    stream.write_all(b"0\r\n\r\n").unwrap();
}
