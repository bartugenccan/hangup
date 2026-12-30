use std::io::{BufRead, BufReader, BufWriter, Write};
use std::net::{TcpListener, TcpStream};
use std::process;
use std::thread;
use std::time::Duration;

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

fn respond(stream: TcpStream) {
    let mut reader = BufReader::new(&stream);
    let mut request_line = String::new();
    reader.read_line(&mut request_line).unwrap();
    let path = match request_line.split_whitespace().nth(1) {
        Some(p) => p,
        None => return,
    };
    println!("path: {path}");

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

    if path == "/stream" {
        send_tokens(stream);
    } else {
        send_hello(stream);
    }
}

fn send_hello(mut stream: TcpStream) {
    stream.write_all(b"HTTP/1.1 200 OK\r\n").unwrap();
    stream.write_all(b"Transfer-Encoding: chunked\r\n").unwrap();
    stream.write_all(b"\r\n").unwrap();
    write_chunk(&mut stream, "hello");
    stream.write_all(b"0\r\n\r\n").unwrap();
}

fn send_tokens(stream: TcpStream) {
    let mut stream = BufWriter::new(stream);
    stream.write_all(b"HTTP/1.1 200 OK\r\n").unwrap();
    stream.write_all(b"Transfer-Encoding: chunked\r\n").unwrap();
    stream
        .write_all(b"Content-Type: text/event-stream\r\n")
        .unwrap();
    stream.write_all(b"\r\n").unwrap();

    let tokens = ["Hel", "lo", " wor", "ld", "!"];

    for token in tokens {
        write_chunk(&mut stream, &format!("data: {token}\n\n"));
        stream.flush().unwrap();
        thread::sleep(Duration::from_millis(200));
    }

    write_chunk(&mut stream, "data: [DONE]\n\n");
    stream.write_all(b"0\r\n\r\n").unwrap();
}

fn write_chunk(out: &mut impl Write, data: &str) {
    let chunk = format!("{:x}\r\n{}\r\n", data.len(), data);
    out.write_all(chunk.as_bytes()).unwrap();
}
