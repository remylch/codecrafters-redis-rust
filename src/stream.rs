use crate::store::{Store, StoreObject, StoredValue, StreamObject};
use crate::stream_id;
use crate::stream_id::{StreamId, StreamIdVerifier, StreamSequenceId, StreamTimestamp};
use std::collections::HashMap;
use std::env;
use std::time::{SystemTime, UNIX_EPOCH};
use crate::xrange_arg::XRangeArg;

pub(crate) trait StreamStoreTrait {
    fn xadd(
        &mut self,
        key: String,
        stream_key: &mut StreamId,
        values: HashMap<String, String>,
    ) -> Result<StreamId, String>;

    fn xrange(&self, key: String, start: XRangeArg, end: XRangeArg) -> Vec<StoreObject>;
}

impl StreamStoreTrait for Store {
    fn xadd(
        &mut self,
        key: String,
        stream_id: &mut StreamId,
        values: HashMap<String, String>,
    ) -> Result<StreamId, String> {
        if stream_id.is_only_wildcard() {
            let timestamp = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64;
            stream_id.timestamp = StreamTimestamp::Number(timestamp);
            stream_id.sequence_id = StreamSequenceId::Number(0);
        }

        let last_stream_id = if let Some(stored_value) = self.get_value(&key) {
            match stored_value {
                StoredValue::Stream(stream_entries) => stream_entries
                    .last()
                    .and_then(|entry| Some(entry.clone().stream_id)),
                _ => {
                    return Err(
                        "WRONGTYPE Operation against a key holding the wrong kind of value"
                            .to_string(),
                    );
                }
            }
        } else {
            None
        };

        if let Some(last_id) = &last_stream_id {
            if stream_id.has_sequence_wildcard() {
                stream_id.sequence_id = match last_id.sequence_id {
                    StreamSequenceId::Number(num) => {
                        if stream_id.timestamp != last_id.timestamp {
                            StreamSequenceId::Number(0)
                        } else {
                            StreamSequenceId::Number(num + 1)
                        }
                    }
                    StreamSequenceId::Wildcard => StreamSequenceId::Number(0),
                };
            }

            if let Err(result) =
                self.is_new_stream_id_valid("XADD".to_string(), last_id.clone(), stream_id.clone())
            {
                return Err(result);
            }
        } else {
            let dummy_prev = StreamId {
                timestamp: StreamTimestamp::Number(0),
                sequence_id: StreamSequenceId::Number(0),
            };

            if stream_id.has_sequence_wildcard() {
                stream_id.sequence_id = if stream_id.timestamp == StreamTimestamp::Number(0) {
                    StreamSequenceId::Number(1) // 0-0 not allowed, so use 0-1
                } else {
                    StreamSequenceId::Number(0)
                };
            }

            if let Err(result) =
                self.is_new_stream_id_valid("XADD".to_string(), dummy_prev, stream_id.clone())
            {
                return Err(result);
            }
        }

        // Now add the entry - use mutable borrow here
        if let Some(stored_value) = self.get_value_mut(&key) {
            match stored_value {
                StoredValue::Stream(stream_entries) => {
                    stream_entries.push(StreamObject {
                        stream_id: stream_id.clone(),
                        fields: values,
                    });
                }
                _ => {
                    return Err(
                        "WRONGTYPE Operation against a key holding the wrong kind of value"
                            .to_string(),
                    );
                }
            }
        } else {
            // Create new stream using direct data insertion
            let obj = StoreObject {
                value: StoredValue::Stream(vec![StreamObject {
                    stream_id: stream_id.clone(),
                    fields: values,
                }]),
                expire_at: None,
            };
            self.data.insert(key, obj);
        }

        Ok(stream_id.clone())
    }

    fn xrange(&self, key: String, start: XRangeArg, end: XRangeArg) -> Vec<StoreObject> {
        let mut result = Vec::new();

        if let Some(stored_value) = self.get_value(&key) {
            match stored_value {
                StoredValue::Stream(entries) => {

                    for entry in entries {
                        let stream_id = &entry.stream_id;

                        let start_stream_id = start.to_stream_id();
                        let end_stream_id = end.to_stream_id();

                        if stream_id.timestamp >= start_stream_id.clone().unwrap().timestamp &&
                            stream_id.timestamp <= end_stream_id.clone().unwrap().timestamp {

                            match stream_id.sequence_id {
                                StreamSequenceId::Wildcard => {
                                    let obj = StoreObject {
                                        value: StoredValue::Stream(vec![entry.clone()]),
                                        expire_at: None,
                                    };
                                    result.push(obj);
                                    continue;
                                },
                                StreamSequenceId::Number(sequence_id) => {
                                    let start_seq = match start_stream_id.unwrap().sequence_id {
                                        StreamSequenceId::Wildcard => 0,
                                        StreamSequenceId::Number(num) => num,
                                    };

                                    let end_seq = match end_stream_id.unwrap().sequence_id {
                                        StreamSequenceId::Wildcard => u128::MAX,
                                        StreamSequenceId::Number(num) => num,
                                    };

                                    if sequence_id >= start_seq && sequence_id <= end_seq {

                                        let obj = StoreObject {
                                            value: StoredValue::Stream(vec![entry.clone()]),
                                            expire_at: None,
                                        };
                                        result.push(obj);

                                    } else {
                                        continue;
                                    }
                                }
                            }

                        } else {
                            break;
                        }
                    }
                }
                _ => {}
            }
        }

        result
    }
}
