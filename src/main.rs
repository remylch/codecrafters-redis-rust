#![allow(unused_imports)]

use std::arch::aarch64::uint8x8_t;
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
                    if line.starts_with("*") {
                        if let Some(command) = parse_resp_command(&mut buf_reader) {
                            if command.name == "PING" {
                                handle_ping_command(&mut stream);
                            }
                            if command.name == "ECHO" {
                                handle_echo_command(&mut stream, command);
                            }
                        }
                    }
                }
                Err(_) => break,
            }
        }

    });
}

fn parse_resp_command(buf_reader: &mut BufReader<TcpStream>) -> Option<Command> {
    let mut line = String::new();

    if buf_reader.read_line(&mut line).is_ok() && line.starts_with("*") {
        let arg_nb = line[1..].trim().parse::<usize>().unwrap_or(0);

        if arg_nb == 0 {
            return None;
        }

        let mut command = Command::New(arg_nb);

        for i in 0..arg_nb {
            line.clear();

            // Read bulk string length line (e.g., "$4")
            if buf_reader.read_line(&mut line).is_ok() && line.starts_with('$') {
                let length: usize = line[1..].trim().parse().ok()?;
                let mut buffer = vec![0u8; length];

                buf_reader.read_exact(&mut buffer).ok()?;

                let arg = String::from_utf8(buffer).ok()?;

                if i == 0 {
                    command.name = arg;
                } else {
                    command.args.push(arg)
                }

                // Consume final \r\n
                line.clear();
                buf_reader.read_line(&mut line).ok()?;
            }
        }

        return Some(command);
    }

    None
}

fn handle_echo_command(stream: &mut TcpStream, command: Command) {
    let response = format!("+{}\r\n", command.args[0]);
    stream.write_all(response.as_bytes()).unwrap();
    stream.flush().unwrap();
}


fn handle_ping_command(stream: &mut TcpStream) {
    stream.write_all(b"+PONG\r\n").unwrap();
    stream.flush().unwrap();
}

struct Command {
    nb_arg: usize,
    name: String,
    args: Vec<String>,
}

impl Command {
    pub fn New(nb_args: usize) -> Command {
        Command {
            nb_arg: nb_args,
            name: String::new(),
            args: Vec::new(),
        }
    }
}
