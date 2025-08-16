use std::any::Any;
use std::ops::Add;
use std::sync::{Arc, Mutex};
use std::thread;
use std::thread::current;
use std::time::{Duration, Instant};

pub(crate) trait StoreTrait {
    fn set(&mut self, key: String, value: String, expiry: Option<u64>);
    fn get(&mut self, key: String) -> Option<String>;
}

pub(crate) trait ArrayStoreTrait {
    fn rpush(&mut self, key: String, values: Vec<String>) -> u32;
    fn lpush(&mut self, key: String, values: Vec<String>) -> u32;
    fn lrange(&mut self, key: String, start: i16, end: i16) -> Vec<String>;
}

pub(crate) struct StoreObject {
    value: String,
    expire_at: Option<Instant>,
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
            value,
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
            count += existing.value.clone().split(',').count() as u32;

            for value in values.iter().rev() {
                println!("previous {}", existing.value);
                existing.value = value.clone() + "," + &existing.value;
                println!("next {}", existing.value);
            }
        } else {
            let mut reversed_values = values.clone();
            reversed_values.reverse();

            self.data.insert(
                key.clone(),
                StoreObject {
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
            println!("lrange: stored value = '{}'", obj.value);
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

            let result = items[start_idx..=end_idx]
                .iter()
                .map(|s| s.to_string())
                .collect();

            println!("lrange: returning {:?}", result);

            result
        } else {
            Vec::new()
        }
    }
}

pub fn start_expiry_cleanup(store: Arc<Mutex<Store>>) {
    thread::spawn(move || loop {
        thread::sleep(Duration::from_millis(50));
        if let Ok(mut store_guard) = store.try_lock() {
            store_guard.cleanup_expired();
            drop(store_guard);
        }
    });
}
