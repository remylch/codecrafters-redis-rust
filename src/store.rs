use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::iter::Map;
use std::ops::Add;
use std::sync::{Arc, Mutex};
use std::thread;
use std::thread::current;
use std::time::{Duration, Instant};
use crate::stream_id::StreamId;

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum StoredType {
    String,
    List,
    Set,
    ZSet,
    Hash,
    Stream,
    None,
}

impl StoredType {
    pub fn value(&self) -> &str {
        match self {
            StoredType::String => "string",
            StoredType::List => "list",
            StoredType::Set => "set",
            StoredType::ZSet => "zset",
            StoredType::Hash => "hash",
            StoredType::Stream => "stream",
            StoredType::None => "none",
        }
    }
}

pub(crate) trait StoreTrait {
    fn set(&mut self, key: String, value: String, expiry: Option<u64>);
    fn get(&mut self, key: String) -> Option<String>;
    fn get_type(&mut self, key: String) -> StoredType;
}

#[derive(Clone, Debug)]
pub(crate) struct StoreObject {
    pub(super) stream_id: Option<StreamId>,
    pub(super) value: String,
    pub(super) expire_at: Option<Instant>,
    pub(super) stored_type: StoredType,
}

pub(crate) struct Store {
    pub(super) data: std::collections::HashMap<String, StoreObject>,
}

impl Store {
    pub fn new() -> Store {
        Store {
            data: std::collections::HashMap::new(),
        }
    }

    pub fn cleanup_expired(&mut self) {
        let now = Instant::now();
        self.data.retain(|_, obj| match obj.expire_at {
            Some(expire_time) => now < expire_time,
            None => true,
        });
    }
}

impl StoreTrait for Store {
    fn set(&mut self, key: String, value: String, expiry: Option<u64>) {
        let creation_date = Instant::now();

        let obj = StoreObject {
            stream_id: None,
            value,
            stored_type: StoredType::String,
            expire_at: expiry.map(|exp| creation_date + Duration::from_millis(exp)),
        };

        self.data.insert(key, obj);
    }

    fn get(&mut self, key: String) -> Option<String> {
        match self.data.get(&key) {
            None => None,
            Some(obj) => Some(obj.value.clone()),
        }
    }

    fn get_type(&mut self, key: String) -> StoredType {
        match self.data.get(&key) {
            None => StoredType::None,
            Some(obj) => obj.stored_type.clone(),
        }
    }
}

pub fn start_expiry_cleanup(store: Arc<Mutex<Store>>) {
    thread::spawn(move || loop {
        thread::sleep(Duration::from_millis(10));
        if let Ok(mut store_guard) = store.try_lock() {
            store_guard.cleanup_expired();
            drop(store_guard);
        }
    });
}
