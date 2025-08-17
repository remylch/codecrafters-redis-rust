use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::iter::Map;
use std::ops::Add;
use std::sync::{Arc, Mutex};
use std::thread;
use std::thread::current;
use std::time::{Duration, Instant};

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

pub(crate) trait ArrayStoreTrait {
    fn rpush(&mut self, key: String, values: Vec<String>) -> u32;
    fn lpush(&mut self, key: String, values: Vec<String>) -> u32;
    fn lrange(&mut self, key: String, start: i16, end: i16) -> Vec<String>;
    fn llen(&mut self, key: String) -> u32;
    fn lpop(&mut self, key: String, nb_items: Option<u16>) -> Option<Vec<String>>;
}

pub(crate) trait StreamStoreTrait {
    fn xadd(&mut self, key: String, stream_key:String, values: HashMap<String, String>) -> String;
}

pub(crate) struct StoreObject {
    id: Option<String>, // Used for stream keys
    value: String,
    expire_at: Option<Instant>,
    stored_type: StoredType,
}

pub(crate) struct Store {
    data: std::collections::HashMap<String, StoreObject>,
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
            id: None,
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

impl ArrayStoreTrait for Store {
    fn rpush(&mut self, key: String, values: Vec<String>) -> u32 {
        let mut count: u32 = 0;
        let concatenated_new_values = values.join(",");

        if let Some(existing) = self.data.get_mut(&key) {
            count += existing.value.clone().split(',').count() as u32;
            existing.value.push_str(",");
            existing.value.push_str(&concatenated_new_values);
        } else {
            self.data.insert(
                key.clone(),
                StoreObject {
                    id: None,
                    stored_type: StoredType::List,
                    value: concatenated_new_values.clone(),
                    expire_at: None,
                },
            );
        }

        count += values.len() as u32;
        count
    }

    fn lpush(&mut self, key: String, values: Vec<String>) -> u32 {
        let mut count: u32 = 0;

        if let Some(existing) = self.data.get_mut(&key) {
            count += existing.value.split(',').count() as u32;

            for value in values.iter() {
                existing.value = value.clone() + "," + &existing.value;
            }
        } else {
            let mut reversed_values = values.clone();
            reversed_values.reverse();

            self.data.insert(
                key.clone(),
                StoreObject {
                    id: None,
                    stored_type: StoredType::List,
                    value: reversed_values.join(","),
                    expire_at: None,
                },
            );
        }

        count += values.len() as u32;
        count
    }

    fn lrange(&mut self, key: String, start: i16, end: i16) -> Vec<String> {
        if let Some(obj) = self.data.get(&key) {
            let items: Vec<&str> = obj.value.split(",").collect();
            let len = items.len() as i16;

            if len == 0 {
                return Vec::new();
            }

            let start_idx = if start < 0 {
                (len + start).max(0) as usize
            } else {
                (start as usize).min(len as usize)
            };

            let end_idx = if end < 0 {
                (len + end).max(0) as usize
            } else {
                (end as usize).min(len as usize - 1)
            };

            if start_idx > end_idx {
                return Vec::new();
            };

            items[start_idx..=end_idx]
                .iter()
                .map(|s| s.to_string())
                .collect()
        } else {
            Vec::new()
        }
    }

    fn llen(&mut self, key: String) -> u32 {
        if let Some(obj) = self.data.get(&key) {
            obj.value.split(',').count() as u32
        } else {
            0
        }
    }

    fn lpop(&mut self, key: String, nb_items: Option<u16>) -> Option<Vec<String>> {
        if let Some(obj) = self.data.get_mut(&key) {
            let mut items: Vec<&str> = obj.value.split(',').collect();

            if items.is_empty() {
                return None;
            }

            let nb = if let Some(nb) = nb_items {
                nb as usize
            } else {
                1
            };

            let mut removed_items = Vec::new();

            for _ in 0..nb {
                let item = items.remove(0).to_string();
                removed_items.push(item);
            }

            if items.is_empty() {
                self.data.remove(&key);
            } else {
                obj.value = items.join(",");
            }

            Some(removed_items)
        } else {
            None
        }
    }
}

impl StreamStoreTrait for Store {
    fn xadd(&mut self, key: String, stream_key: String, values: HashMap<String, String>) -> String {
        let values = values
            .iter()
            .map(|(k, v)| format!("{}:{}", k, v))
            .collect::<Vec<String>>()
            .join(",");

        let obj = StoreObject {
            id: Some(stream_key.clone()),
            expire_at: None,
            stored_type: StoredType::Stream,
            value: values,
        };

        self.data.insert(key.clone(), obj);
        stream_key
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
