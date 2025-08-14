#![allow(unused_imports)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    for stream in listener.incoming() {
        match stream {
            Ok(_stream) => {
                handle_connection(_stream);
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}

fn handle_connection(mut stream: TcpStream) {
    thread::spawn(move || {
        let stream_clone = stream.try_clone().unwrap();
        let mut buf_reader = BufReader::new(stream_clone);

        loop {
            let mut line = String::new();
            match buf_reader.read_line(&mut line) {
                Ok(0) => break,
                Ok(_) => {
                    line = line.trim().to_string();

                    if line.starts_with("*") {
                        if let Some(command) = parse_resp_command(&mut buf_reader) {
                            if command.to_uppercase() == "PING" {
                                handle_ping_command(&mut stream);
                            }
                        }
                    }
                }
                Err(_) => break,
            }
        }

    });
}

fn parse_resp_command(buf_reader: &mut BufReader<TcpStream>) -> Option<String> {
    let mut line = String::new();

    // Read bulk string length line (e.g., "$4")
    if buf_reader.read_line(&mut line).is_ok() && line.starts_with('$') {
        let length: usize = line[1..].trim().parse().ok()?;
        let mut buffer = vec![0u8; length];

        buf_reader.read_exact(&mut buffer).ok()?;

        // Consume final \r\n
        line.clear();
        buf_reader.read_line(&mut line).ok()?;

        return Some(String::from_utf8(buffer).ok()?);
    }
    None
}

fn handle_ping_command(stream: &mut TcpStream) {
    stream.write_all(b"+PONG\r\n").unwrap();
    stream.flush().unwrap();
}