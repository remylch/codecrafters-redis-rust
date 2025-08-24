use crate::store::{Store, StoreObject, StoredValue};

pub(crate) trait ArrayStoreTrait {
    fn rpush(&mut self, key: String, values: Vec<String>) -> u32;
    fn lpush(&mut self, key: String, values: Vec<String>) -> u32;
    fn lrange(&mut self, key: String, start: i16, end: i16) -> Vec<String>;
    fn llen(&mut self, key: String) -> u32;
    fn lpop(&mut self, key: String, nb_items: Option<u16>) -> Option<Vec<String>>;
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
                    stream_id: None,
                    stored_type: StoredValue::List,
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
                    stream_id: None,
                    stored_type: StoredValue::List,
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