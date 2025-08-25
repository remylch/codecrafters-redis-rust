#![allow(unused_imports)]

mod command;
mod store;
mod stream;
mod array;
mod stream_id;
mod operator;
mod xrange_arg;

use std::collections::HashMap;
use crate::command::Command;
use crate::store::{Store, StoreTrait, StoredValue};
use std::fmt::format;
use std::hash::Hash;
use std::io::{BufRead, BufReader, Read, Write};
use std::iter::Map;
use std::net::{TcpListener, TcpStream};
use std::ops::{Add, Deref};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use crate::array::ArrayStoreTrait;
use crate::operator::Operator;
use crate::stream::{ StreamStoreTrait};
use crate::stream_id::{StreamId, StreamTimestamp};
use crate::xrange_arg::XRangeArg;

fn main() {
    let store = Arc::new(Mutex::new(Store::new()));
    store::start_expiry_cleanup(Arc::clone(&store));

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    for stream in listener.incoming() {
        match stream {
            Ok(_stream) => {
                handle_connection(_stream, Arc::clone(&store));
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}

fn handle_connection(mut stream: TcpStream, store: Arc<Mutex<Store>>) {
    thread::spawn(move || {
        let stream_clone = stream.try_clone().unwrap();
        let mut buf_reader = BufReader::new(stream_clone);

        loop {
            if let Some(command) = parse_resp_command(&mut buf_reader) {
                match command.name.as_str() {
                    "PING" => handle_ping_command(&mut stream),
                    "ECHO" => handle_echo_command(&mut stream, command),
                    "TYPE" => handle_type_command(&mut stream, command, Arc::clone(&store)),
                    "SET" => handle_set_command(&mut stream, command, Arc::clone(&store)),
                    "GET" => handle_get_command(&mut stream, command, Arc::clone(&store)),
                    "RPUSH" => handle_rpush_command(&mut stream, command, Arc::clone(&store)),
                    "LPUSH" => handle_lpush_command(&mut stream, command, Arc::clone(&store)),
                    "LRANGE" => handle_lrange_command(&mut stream, command, Arc::clone(&store)),
                    "LLEN" => handle_llen_command(&mut stream, command, Arc::clone(&store)),
                    "LPOP" => handle_lpop_command(&mut stream, command, Arc::clone(&store)),
                    "BLPOP" => handle_blpop_command(&mut stream, command, Arc::clone(&store)),
                    "XADD" => handle_xadd_command(&mut stream, command, Arc::clone(&store)),
                    "XRANGE" => handle_xrange_command(&mut stream, command, Arc::clone(&store)),
                    "XREAD" => handle_xread_command(&mut stream, command, Arc::clone(&store)),
                    _ => write_stream(&mut stream, format!("-ERR unknown command '{}'\r\n", command.name)),
                }
            } else {
                break;
            }
        }
    });
}

fn handle_xread_command(stream: &mut TcpStream, command: Command, store: Arc<Mutex<Store>>) {
    write_stream(stream, "-ERR xread command not implemented yet\r\n".to_string());
}

fn handle_xrange_command(stream: &mut TcpStream, command: Command, store: Arc<Mutex<Store>>) {
    if command.args.len() < 3 {
        write_stream(stream, "-ERR wrong number of arguments for 'xrange' command\r\n".to_string());
        return;
    }

    let key = command.args[0].clone();
    let first_arg = command.args[1].clone();
    let second_arg = command.args[2].clone();

    let start_timestamp_result = XRangeArg::new(first_arg);
    let end_timestamp_result =  XRangeArg::new(second_arg);

    if start_timestamp_result.is_err() || end_timestamp_result.is_err() {
        write_stream(stream, format!("-{}\r\n", start_timestamp_result.err().unwrap_or_else(|| end_timestamp_result.err().unwrap())));
        return;
    }

    let store_guard = store.lock().unwrap();

    let result = store_guard.xrange(
        key,
        start_timestamp_result.unwrap(),
        end_timestamp_result.unwrap()
    );

    write_stream(stream, format!("*{}\r\n", result.len()));

    result.iter().for_each(|item| {
        let data = item.value.as_stream().unwrap();

        data.iter().for_each(|stream_object| {
            write_stream(stream, "*2\r\n".to_string());
            let stream_id = stream_object.clone().stream_id;

            write_stream(stream, format!("${}\r\n{}\r\n", stream_id.to_string().len(), stream_id.to_string()));

            // Key value pair length
            write_stream(stream, format!("*{}\r\n", stream_object.fields.len() * 2));
            stream_object.fields.iter().for_each(|field| {
                write_stream(stream, format!("${}\r\n{}\r\n", field.0.len(), field.0));
                write_stream(stream, format!("${}\r\n{}\r\n", field.1.len(), field.1));
            });
        })
    })

}

fn handle_xadd_command(stream: &mut TcpStream, command: Command, store: Arc<Mutex<Store>>) {
    if command.args.len() < 2 {
        write_stream(stream, "-ERR wrong number of arguments for 'xadd' command\r\n".to_string());
        return;
    }

    let key = command.args[0].clone();
    let stream_id = StreamId::new(command.args[1].clone(), "XADD".to_string()) ;

    if stream_id.clone().is_err() {
        write_stream(stream, format!("-{}\r\n", stream_id.err().unwrap()));
        return;
    }

    let key_value_pairs: HashMap<String, String> = command.args[2..]
        .chunks(2)
        .map(|chunk| (chunk[0].clone(), chunk[1].clone()))
        .collect();

    let mut store_guard = store.lock().unwrap();

    match store_guard.xadd(key.clone(), &mut stream_id.unwrap().clone(), key_value_pairs) {
        Ok(stream_id) => {
            write_stream(stream, format!("${}\r\n{}\r\n", stream_id.to_string().len(), stream_id.to_string()))
        },
        Err(err) => {
            println!("error: {}", err);
            write_stream(stream, format!("-{}\r\n", err))
        },
    }
}

fn handle_type_command(stream: &mut TcpStream, command: Command, store: Arc<Mutex<Store>>) {
    if command.args.len() != 1 {
        write_stream(stream, "-ERR wrong number of arguments for 'type' command\r\n".to_string());
        return;
    }

    let key = command.args[0].clone();
    let mut store_guard = store.lock().unwrap();

    let stored_type = store_guard.get_type(key);
    write_stream(stream, format!("+{}\r\n", stored_type));
}

fn handle_blpop_command(stream: &mut TcpStream, command: Command, store: Arc<Mutex<Store>>) {
    if command.args.len() != 2 {
        write_stream(stream, "-ERR wrong number of arguments for 'blpop' command\r\n".to_string());
        return;
    }

    let key = command.args[0].clone();
    let timeout = command.args[1].parse::<f64>();

    let end_time = if timeout.is_err() || timeout.clone().unwrap() == 0f64 {
        None
    } else {
        Some(Instant::now().add(Duration::from_secs_f64(timeout.unwrap())))
    };

    loop {
        {
            let mut store_guard = store.lock().unwrap();
            if let Some(values) = store_guard.lpop(key.clone(), Some(1)) {
                write_stream(stream, format!("*2\r\n${}\r\n{}\r\n", key.len(), key));
                write_stream(stream, format!("${}\r\n{}\r\n", values[0].len(), values[0]));
                return;
            }
        } // Lock is released here

        if let Some(end) = end_time {
            if Instant::now() >= end {
                write_stream(stream, "$-1\r\n".to_string());
                return;
            }
        }

        thread::sleep(Duration::from_millis(50));
    }
}

fn handle_lpop_command(stream: &mut TcpStream, command: Command, store: Arc<Mutex<Store>>) {
    if command.args.len() > 2 {
        write_stream(stream, "-ERR wrong number of arguments for 'lpop' command\r\n".to_string());
        return;
    }

    let key = command.args[0].clone();
    let nb_items_to_remove = if command.args.len() > 1 {
        command.args[1].parse::<u16>().ok()
    } else {
        None
    };

    let mut store_guard = store.lock().unwrap();

    match store_guard.lpop(key, nb_items_to_remove) {
        Some(values) => {
            if values.len() == 1 {
                write_stream(stream, format!("${}\r\n{}\r\n", values[0].len(), values[0]));
            } else {
                write_stream(stream, format!("*{}\r\n", values.len()));
                values
                    .iter()
                    .for_each(|v| write_stream(stream, format!("${}\r\n{}\r\n", v.len(), v)));
            }
        }
        None => write_stream(stream, "$-1\r\n".to_string()),
    }
}

fn handle_llen_command(stream: &mut TcpStream, command: Command, store: Arc<Mutex<Store>>) {
    if command.args.len() != 1 {
        write_stream(stream, "-ERR wrong number of arguments for 'llen' command\r\n".to_string());
        return;
    }

    let key = command.args[0].clone();
    let mut store_guard = store.lock().unwrap();

    let count = store_guard.llen(key);
    write_stream(stream, format!(":{}\r\n", count));
}

fn handle_lpush_command(stream: &mut TcpStream, command: Command, store: Arc<Mutex<Store>>) {
    if command.args.len() < 2 {
        write_stream(stream, "-ERR wrong number of arguments for 'rpush' command\r\n".to_string());
        return;
    }

    let mut store_guard = store.lock().unwrap();

    let key = command.args[0].clone();
    let values = command.args[1..].to_vec();

    let count = store_guard.lpush(key, values);

    let response = format!(":{}\r\n", count);
    write_stream(stream, response);
}

fn handle_lrange_command(stream: &mut TcpStream, command: Command, store: Arc<Mutex<Store>>) {
    if command.args.len() < 3 {
        write_stream(stream, "-ERR wrong number of arguments for 'lrange' command\r\n".to_string());
        return;
    }

    let mut store_guard = store.lock().unwrap();

    let key = command.args[0].clone();
    let start = command.args[1].parse::<i16>().unwrap();
    let end = command.args[2].parse::<i16>().unwrap();

    let values = store_guard.lrange(key, start, end);

    write_stream(stream, format!("*{}\r\n", values.len()));
    values
        .iter()
        .for_each(|item| write_stream(stream, format!("${}\r\n{}\r\n", item.len(), item)));
}

fn handle_rpush_command(stream: &mut TcpStream, command: Command, store: Arc<Mutex<Store>>) {
    if command.args.len() < 2 {
        write_stream(stream, "-ERR wrong number of arguments for 'rpush' command\r\n".to_string());
        return;
    }

    let mut store_guard = store.lock().unwrap();

    let key = command.args[0].clone();
    let values = command.args[1..].to_vec();
    let count = store_guard.rpush(key, values);
    write_stream(stream, format!(":{}\r\n", count));
}

fn handle_get_command(stream: &mut TcpStream, command: Command, store: Arc<Mutex<Store>>) {
    if command.args.len() == 0 {
        let response = "-ERR wrong number of arguments for 'get' command\r\n";
        write_stream(stream, response.to_string());
        return;
    }

    let key = command.args[0].clone();
    let mut store_guard = store.lock().unwrap();

    match store_guard.get(key) {
        None => write_stream(stream, "$-1\r\n".to_string()),
        Some(value) => {
            match value {
                StoredValue::String(v) =>        write_stream(stream, format!("${}\r\n{}\r\n", v.len(), v)),
                _ => {
                    let response = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
                    write_stream(stream, response.to_string());
                    return;
                }
            }
        },
    }
}

fn handle_set_command(stream: &mut TcpStream, command: Command, store: Arc<Mutex<Store>>) {
    if command.args.len() < 2 {
        let response = "-ERR wrong number of arguments for 'set' command\r\n";
        write_stream(stream, response.to_string());
        return;
    }

    let key = command.args[0].clone();
    let value = command.args[1].clone();
    let mut expiry: Option<u64> = None;

    for (i, arg) in command.args.iter().enumerate().skip(2) {
        if arg.to_uppercase() == "PX" && command.args[i + 1].parse::<u64>().is_ok() {
            expiry = Some(command.args[i + 1].parse::<u64>().unwrap());
        }
    }

    let mut store_guard = store.lock().unwrap();

    store_guard.set(key, StoredValue::String(value), expiry);
    write_stream(stream, "+OK\r\n".to_string());
}

fn handle_echo_command(stream: &mut TcpStream, command: Command) {
    write_stream(stream, format!("+{}\r\n", command.args[0]));
}

fn handle_ping_command(stream: &mut TcpStream) {
    write_stream(stream,  "+PONG\r\n".to_string());
}

fn parse_resp_command(buf_reader: &mut BufReader<TcpStream>) -> Option<Command> {
    let mut line = String::new();

    if buf_reader.read_line(&mut line).is_ok() && line.starts_with("*") {
        let arg_nb = line[1..].trim().parse::<usize>().unwrap_or(0);

        if arg_nb == 0 {
            return None;
        }

        let mut command = Command::new();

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

fn generate_stream_key(sequence_number: u128) -> String {
    format!("{}-{}", SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis(), sequence_number)
}

fn write_stream(stream: &mut TcpStream, response: String) {
    stream.write_all(response.as_bytes()).unwrap();
    stream.flush().unwrap();
}
