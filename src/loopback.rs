//! The page on this computer that a browser returns to after signing in.
//!
//! Answers one request per connection and closes it. Browsers like to keep connections open, and to open
//! some ahead of time without a word, so each gets a thread of its own.

use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};

/// Far more than a sign-in reply needs.
const LONGEST_REQUEST: usize = 64 * 1024;

pub struct Loopback {
    visits: Receiver<Visit>,
    closed: Arc<AtomicBool>,
    listening: Option<std::thread::JoinHandle<()>>,
}

pub struct Visit {
    /// The path and query asked for.
    pub target: String,
    stream: TcpStream,
}

impl Loopback {
    pub fn open(host: &str, port: u16) -> Result<Self> {
        let end = Instant::now() + Duration::from_secs(5);
        let listener = loop {
            match TcpListener::bind((host, port)) {
                Ok(listener) => break listener,
                Err(e) if Instant::now() > end => {
                    bail!("could not listen on port {port} for the sign-in, is another program using it? ({e})")
                }
                Err(_) => std::thread::sleep(Duration::from_millis(50)),
            }
        };
        listener.set_nonblocking(true)?;
        let (send, visits) = channel();
        let closed = Arc::new(AtomicBool::new(false));
        let done = closed.clone();
        let listening = std::thread::spawn(move || {
            while !done.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let send = send.clone();
                        std::thread::spawn(move || {
                            if let Some(visit) = read(stream) {
                                let _ = send.send(visit);
                            }
                        });
                    }
                    Err(e) => {
                        // Nobody there yet, or a visitor who left again.
                        if e.kind() != ErrorKind::Interrupted {
                            std::thread::sleep(Duration::from_millis(20));
                        }
                    }
                }
            }
        });
        Ok(Loopback { visits, closed, listening: Some(listening) })
    }

    /// The next visit, or nothing when the time is up.
    pub fn next(&self, within: Duration) -> Option<Visit> {
        self.visits.recv_timeout(within).ok()
    }
}

impl Drop for Loopback {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Relaxed);
        if let Some(thread) = self.listening.take() {
            // The port is free once this returns.
            let _ = thread.join();
        }
    }
}

fn read(mut stream: TcpStream) -> Option<Visit> {
    stream.set_nonblocking(false).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(60))).ok()?;
    stream.set_write_timeout(Some(Duration::from_secs(5))).ok()?;
    let mut request = Vec::new();
    let mut some = [0; 4096];
    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = stream.read(&mut some).ok().filter(|&n| n > 0)?;
        request.extend_from_slice(&some[..n]);
        if request.len() > LONGEST_REQUEST {
            return None;
        }
    }
    let text = String::from_utf8_lossy(&request);
    let mut line = text.lines().next()?.split(' ');
    let (method, target) = (line.next()?, line.next()?);
    (method == "GET" && target.starts_with('/')).then(|| Visit { target: target.to_string(), stream })
}

impl Visit {
    pub fn answer(mut self, status: &str, text: &str) {
        let reply = format!(
            "HTTP/1.1 {status}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
            text.len()
        );
        let _ = self.stream.write_all(reply.as_bytes());
        let _ = self.stream.flush();
    }
}
