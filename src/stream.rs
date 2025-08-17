use std::collections::HashMap;
use crate::store::{Store, StoreObject, StoredType};

pub(crate) trait StreamStoreTrait {
    fn xadd(&mut self, key: String, stream_key:String, values: HashMap<String, String>) -> Result<String, String>;
}

impl StreamStoreTrait for Store {
    fn xadd(&mut self, key: String, stream_id: String, values: HashMap<String, String>) -> Result<String, String> {
        let last_stream_entry = self.data.get(&key);

        if let Some(entry) = last_stream_entry {
            if entry.stored_type == StoredType::Stream {
                let result = self.is_new_stream_id_valid("XADD".to_string(), entry.clone().id.unwrap(), stream_id.clone());

                if result.is_err() {
                    return Err(result.unwrap_err());
                }

            } else {
                // current key is not stream
            }
        }

        let values = values
            .iter()
            .map(|(k, v)| format!("{}:{}", k, v))
            .collect::<Vec<String>>()
            .join(",");

        let obj = StoreObject {
            id: Some(stream_id.clone()),
            expire_at: None,
            stored_type: StoredType::Stream,
            value: values,
        };

        self.data.insert(key.clone(), obj);
        Ok(stream_id)
    }

}

pub(crate) trait StreamIdVerifier {
    fn is_new_timestamp_valid(&self, command_name: String, prev_timestamp: u16, new_timestamp: u16) -> Result<(), String> {
        if prev_timestamp < new_timestamp {
            Ok(())
        } else {
            Err(format!("ERR The ID specified in {} is equal or smaller than the target stream top item", command_name))
        }
    }

    fn is_new_sequence_id_valid(&self, command_name: String, prev_sequence_id: u128, new_sequence_id: u128) -> Result<(), String> {
        if prev_sequence_id < new_sequence_id {
            Ok(())
        } else {
            Err(format!("ERR The ID specified in {} is equal or smaller than the target stream top item", command_name))
        }
    }

    fn is_new_stream_id_valid(&self, command_name: String, prev_stream_id: String, new_stream_id: String) -> Result<(), String> {
        if new_stream_id == "0-0" {
            return Err(format!("ERR The ID specified in {} must be greater than 0-0", command_name));
        }

        let prev_parts: Vec<&str> = prev_stream_id.split('-').collect();
        let new_parts: Vec<&str> = new_stream_id.split('-').collect();

        if prev_parts.len() != 2 || new_parts.len() != 2 {
            return Err("Invalid format".to_string());
        }

        if let (Ok(prev_timestamp), Ok(new_timestamp)) = (prev_parts[0].parse::<u16>(), new_parts[0].parse::<u16>()) {
            let timestamp_result = self.is_new_timestamp_valid(command_name.clone(), prev_timestamp, new_timestamp);

            if timestamp_result.is_err() {
                return timestamp_result;
            }

        } else {
            return Err("Invalid timestamp format".to_string());
        }

        if let (Ok(prev_sequence_id), Ok(new_sequence_id)) = (prev_parts[1].parse::<u128>(), new_parts[1].parse::<u128>()) {
            let sequence_id_result = self.is_new_sequence_id_valid(command_name, prev_sequence_id, new_sequence_id);

            if sequence_id_result.is_err() {
                sequence_id_result
            } else {
                Ok(())
            }

        } else {
            return Err("Invalid sequence id format".to_string());
        }
    }

}

impl StreamIdVerifier for Store {}