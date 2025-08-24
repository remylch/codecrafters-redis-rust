use std::any::Any;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::Hash;
use std::iter::Map;
use std::ops::Add;
use std::sync::{Arc, Mutex};
use std::thread;
use std::thread::current;
use std::time::{Duration, Instant};
use crate::stream_id::StreamId;

#[derive(Debug, Clone)]
pub(crate) enum StoredValue {
    String(String),
    Stream(Vec<StreamObject>),
    List(Vec<String>),
    Set,
    ZSet,
    Hash,
    None,
}

impl StoredValue {
    pub fn string_type(&self) -> String {
        match self {
            StoredValue::String(_) => "string".to_string(),
            StoredValue::Stream(_) => "stream".to_string(),
            StoredValue::List(_) => "list".to_string(),
            StoredValue::Set => "set".to_string(),
            StoredValue::ZSet => "zset".to_string(),
            StoredValue::Hash => "hash".to_string(),
            StoredValue::None => "none".to_string(),
        }
    }

    pub fn as_stream(&self) -> Option<&Vec<StreamObject>> {
        match self {
            StoredValue::Stream(entries) => Some(entries),
            _ => None,
        }
    }

    pub fn as_stream_mut(&mut self) -> Option<&mut Vec<StreamObject>> {
        match self {
            StoredValue::Stream(entries) => Some(entries),
            _ => None,
        }
    }
}

pub(crate) trait StoreTrait {
    fn set(&mut self, key: String, value: StoredValue, expiry: Option<u64>);
    fn get(&mut self, key: String) -> Option<StoredValue>;
    fn get_type(&mut self, key: String) -> String;
}

#[derive(Clone, Debug)]
pub(crate) struct StoreObject {
    pub(super) value: StoredValue,
    pub(super) expire_at: Option<Instant>,
}

#[derive(Clone, Debug)]
pub(crate) struct StreamObject {
    pub(super) stream_id: StreamId,
    pub(super) fields: HashMap<String, String>,
}

pub(crate) struct Store {
    pub(super) data: HashMap<String, StoreObject>,
}

impl Store {
    pub fn new() -> Store {
        Store {
            data: HashMap::new(),
        }
    }

    pub fn get_value(&self, key: &str) -> Option<&StoredValue> {
        self.data.get(key).map(|obj| &obj.value)
    }

    pub fn get_value_mut(&mut self, key: &str) -> Option<&mut StoredValue> {
        self.data.get_mut(key).map(|obj| &mut obj.value)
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
    fn set(&mut self, key: String, value: StoredValue, expiry: Option<u64>) {
        let creation_date = Instant::now();

        let obj = StoreObject {
            value,
            expire_at: expiry.map(|exp| creation_date + Duration::from_millis(exp)),
        };

        self.data.insert(key, obj);
    }

    fn get(&mut self, key: String) -> Option<StoredValue> {
        match self.data.get(&key) {
            Some(obj) => Some(obj.value.clone()),
            None => None,
        }
    }

    fn get_type(&mut self, key: String) -> String {
        match self.data.get(&key) {
            Some(obj) => obj.value.string_type(),
            None => StoredValue::None.string_type(),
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
