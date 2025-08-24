use std::io::BufRead;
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

        if let Some(stored_value) = self.get_value_mut(&key) {

            match stored_value {
                StoredValue::List(list_items) => {
                    count += list_items.len() as u32;
                    list_items.extend(values.iter().cloned());
                },
                _ => {
                    return 0; // wrong type
                }
            }
        } else {
            self.data.insert(
                key,
                StoreObject {
                    value: StoredValue::List(values.clone()),
                    expire_at: None,
                },
            );
        }

        count += values.len() as u32;
        count
    }

    fn lpush(&mut self, key: String, values: Vec<String>) -> u32 {
        let mut count: u32 = 0;

        if let Some(stored_value) = self.get_value_mut(&key) {
            match stored_value {
                StoredValue::List(list_items) => {
                    count += list_items.len() as u32;

                    for value in values.iter().rev() {
                        list_items.insert(0, value.clone());
                    }
                },
                _ => {
                    return 0; // wrong type
                }
            }
        } else {
            let mut reversed_values = values.clone();
            reversed_values.reverse();

            self.data.insert(
                key.clone(),
                StoreObject {
                    value: StoredValue::List(reversed_values),
                    expire_at: None,
                },
            );
        }

        count += values.len() as u32;
        count
    }

    fn lrange(&mut self, key: String, start: i16, end: i16) -> Vec<String> {
        if let Some(stored_value) = self.get_value(&key) {

            match stored_value {
                StoredValue::List(list_items) => {
                    let len = list_items.len() as i16;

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

                    list_items[start_idx..=end_idx]
                        .iter()
                        .map(|s| s.to_string())
                        .collect()
                },
                _ => Vec::new(), // wrong type
            }

        } else {
            Vec::new()
        }
    }

    fn llen(&mut self, key: String) -> u32 {
        if let Some(stored_value) = self.get_value(&key) {
            match stored_value {
                StoredValue::List(list_items) => list_items.len() as u32,
                _ => 0u32, // wrong type
            }
        } else {
            0
        }
    }

    fn lpop(&mut self, key: String, nb_items: Option<u16>) -> Option<Vec<String>> {
        if let Some(stored_value) = self.get_value_mut(&key) {
            match stored_value {
                StoredValue::List(list_items) => {
                    if list_items.is_empty() {
                        return None;
                    }

                    let nb = nb_items.unwrap_or(1) as usize;
                    let mut removed_items = Vec::new();

                    for _ in 0..nb.min(list_items.len()) {
                        removed_items.push(list_items.remove(0));
                    }

                    if list_items.is_empty() {
                        self.data.remove(&key);
                    }

                    Some(removed_items)
                },
                _ => None // wrong type
            }
        } else {
            None
        }
    }
}