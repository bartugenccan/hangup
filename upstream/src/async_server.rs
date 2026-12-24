//! Async sunucu: tokio + hyper. HTTP ayrıştırmayı ve chunked çerçeveyi hyper yapar.

use crate::Stats;
use async_stream::stream;
use bytes::Bytes;
use futures_util::{Stream, StreamExt, stream::BoxStream};
use http_body_util::StreamBody;
use hyper::{
    Request, Response,
    body::{Frame, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use std::time::Duration;
use std::{
    convert::Infallible,
    process,
    sync::{Arc, atomic::Ordering},
};
use tokio::net::{TcpListener, TcpSocket};
use tokio::time::sleep;

/// Yanıt gövdesi: hyper bundan sırayla parça çeker, her parçayı bir chunk olarak yazar.
type Body = StreamBody<BoxStream<'static, Result<Frame<Bytes>, Infallible>>>;

struct StreamGuard {
    stats: Arc<Stats>,
    generated: usize,
    finished: bool,
}

impl StreamGuard {
    fn new(stats: Arc<Stats>) -> Self {
        stats.active.fetch_add(1, Ordering::Relaxed);
        Self {
            stats,
            generated: 0,
            finished: false,
        }
    }

    fn on_generated(&mut self) {
        self.generated += 1;
        self.stats.generated.fetch_add(1, Ordering::Relaxed);
    }

    fn finish(&mut self) {
        self.finished = true;
    }
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        self.stats.active.fetch_sub(1, Ordering::Relaxed);
        if !self.finished {
            self.stats.gone.fetch_add(1, Ordering::Relaxed);
            eprintln!("client gone: generated={}", self.generated);
        }
    }
}

/// `#[tokio::main]` runtime'ı kurar; bu sayede sync `main`'den düz fonksiyon gibi çağrılır.
#[tokio::main]
pub async fn run(port: u16, tokens: usize, stats: Arc<Stats>) {
    let listener = match listen(port) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("bind başarısız (port {port}): {e}");
            process::exit(1)
        }
    };
    println!("listening on {}", listener.local_addr().unwrap());

    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(pair) => pair,
            Err(e) => {
                eprintln!("accept error: {e}");
                continue;
            }
        };
        println!("accepted connection from {peer}");

        let stats = Arc::clone(&stats);
        tokio::spawn(async move {
            let service = service_fn(move |req| respond(req, tokens, Arc::clone(&stats)));
            // Sync sunucu gibi: her cevaptan sonra bağlantı kapanır.
            if let Err(e) = http1::Builder::new()
                .keep_alive(false)
                .serve_connection(TokioIo::new(stream), service)
                .await
            {
                println!("{peer} connection ended: {e}");
            }
        });
    }
}

async fn respond(
    req: Request<Incoming>,
    n_tokens: usize,
    stats: Arc<Stats>,
) -> Result<Response<Body>, Infallible> {
    let (content_type, body) = match req.uri().path() {
        "/stream" => {
            stats.connections.fetch_add(1, Ordering::Relaxed);
            ("text/event-stream", body(token_stream(n_tokens, stats)))
        }
        "/stats" => ("application/json", body(once(stats.to_json()))),
        _ => ("text/plain", body(once("hello".to_string()))),
    };
    Ok(Response::builder()
        .header("Content-Type", content_type)
        .body(body)
        .unwrap())
}

/// `/stream`'in gövdesi: her `yield` bir SSE olayıdır.
fn token_stream(n_tokens: usize, stats: Arc<Stats>) -> impl Stream<Item = String> + Send + 'static {
    let tokens = ["Hel", "lo", " wor", "ld", "!"];
    stream! {
        let mut guard = StreamGuard::new(stats);
        for token in tokens.iter().cycle().take(n_tokens) {
            guard.on_generated();
            yield format!("data: {token}\n\n");
            sleep(Duration::from_millis(200)).await;
        }
        yield "data: [DONE]\n\n".to_string();
        guard.finish();
    }
}

fn once(text: String) -> impl Stream<Item = String> + Send + 'static {
    futures_util::stream::iter([text])
}

fn body(parts: impl Stream<Item = String> + Send + 'static) -> Body {
    StreamBody::new(parts.map(|s| Ok(Frame::data(Bytes::from(s)))).boxed())
}

fn listen(port: u16) -> std::io::Result<TcpListener> {
    let socket = TcpSocket::new_v4()?;
    socket.set_reuseaddr(true)?;
    socket.bind(([127, 0, 0, 1], port).into())?;
    socket.listen(1024)
}
