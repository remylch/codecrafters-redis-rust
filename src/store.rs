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
    fn lrange(&mut self, key: String, start: u16, end: u16) -> Vec<String>;
}

pub(crate) struct StoreObject {
    value: String,
    updated_at: Instant,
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
            updated_at: creation_date,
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
                    updated_at: Instant::now(),
                    expire_at: None,
                },
            );
        }

        count += values.len() as u32;
        count
    }

    fn lrange(&mut self, key: String, start: u16, end: u16) -> Vec<String> {
        if let Some(obj) = self.data.get(&key) {
            let mut result = Vec::new();
            let mut current_index = 0u16;

            for value in obj.value.split(",") {
                if current_index >= start && current_index <= end {
                    result.push(value.to_string());
                }
                current_index += 1;

                if current_index > end {
                    break;
                }
            }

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
