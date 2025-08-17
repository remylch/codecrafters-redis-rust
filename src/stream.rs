use crate::store::{Store, StoreObject, StoredType};
use std::collections::HashMap;
use std::env;
use std::time::{Instant, SystemTime};
use crate::stream_id;
use crate::stream_id::{StreamId, StreamIdVerifier, StreamSequenceId, StreamTimestamp};

pub(crate) trait StreamStoreTrait {
    fn xadd(
        &mut self,
        key: String,
        stream_key: &mut StreamId,
        values: HashMap<String, String>,
    ) -> Result<StreamId, String>;
}

impl StreamStoreTrait for Store {
    fn xadd(
        &mut self,
        key: String,
        stream_id: &mut StreamId,
        values: HashMap<String, String>,
    ) -> Result<StreamId, String> {
        let last_stream_entry = self.data.get(&key);

        println!("XADD called with key: {}, stream_id: {:?}, values: {:?}", key, stream_id, values);

        if stream_id.is_only_wildcard() {
            stream_id.timestamp = StreamTimestamp::Number(Instant::now().elapsed().as_millis() as u64);
            stream_id.sequence_id = StreamSequenceId::Number(0);

        } else if let Some(entry) = last_stream_entry {
            if entry.stored_type == StoredType::Stream {

                if stream_id.has_sequence_wildcard() {

                    stream_id.sequence_id = match entry.clone().stream_id.unwrap().sequence_id {
                        StreamSequenceId::Number(num) => {
                            if stream_id.timestamp != entry.clone().stream_id.unwrap().timestamp {
                                StreamSequenceId::Number(0)
                            } else {
                                StreamSequenceId::Number(num + 1)
                            }
                        },
                        StreamSequenceId::Wildcard => StreamSequenceId::Number(0) //This case will not happen as we insert as number
                    };

                };

                if let Err(result) = self.is_new_stream_id_valid(
                    "XADD".to_string(),
                    entry.clone().stream_id.unwrap(),
                    stream_id.clone(),
                ) {
                    return Err(result);
                }

            } else {
                Err("XADD command failed: The key already exists but is not a stream".to_string())?;
            }
        } else {
            stream_id.sequence_id = StreamSequenceId::Number(1);
        }

        let values = values
            .iter()
            .map(|(k, v)| format!("{}:{}", k, v))
            .collect::<Vec<String>>()
            .join(",");

        let obj = StoreObject {
            stream_id: Some(stream_id.clone()),
            expire_at: None,
            stored_type: StoredType::Stream,
            value: values,
        };

        println!("{:?}", obj);

        self.data.insert(key.clone(), obj);
        Ok(stream_id.clone())
    }
}


