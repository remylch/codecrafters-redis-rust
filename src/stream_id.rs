use crate::store::Store;

#[derive(Clone, Debug)]
pub(crate) struct StreamId {
    pub timestamp: StreamTimestamp,
    pub sequence_id: StreamSequenceId,
}

#[derive(Clone, Debug, PartialEq, PartialOrd)]
pub(crate) enum StreamTimestamp {
    Number(u64),
    Wildcard,
}

#[derive(Clone, Debug)]
pub(crate) enum StreamSequenceId {
    Number(u128),
    Wildcard,
}

impl StreamId {
    // Creates a new StreamId from a string in the format "timestamp-sequence_id"
    pub(crate) fn new(input: String, command_name: String) -> Result<Self, String> {
        if input == "0-0" {
            return Err(format!(
                "ERR The ID specified in {} must be greater than 0-0",
                command_name
            ));
        }

        let parts: Vec<&str> = input.split('-').collect();

        if parts.len() != 2 {
            return Err("StreamId input invalid format".to_string());
        }

        let timestamp = if parts[0] == "*" {
            StreamTimestamp::Wildcard
        } else {
            let ts = parts[0].parse::<u64>()
                .map_err(|_| "StreamId Invalid timestamp format".to_string())?;
            StreamTimestamp::Number(ts)
        };
        let sequence_id = if parts[1] == "*" {
            StreamSequenceId::Wildcard
        } else {
            let seq = parts[1].parse::<u128>()
                .map_err(|_| "StreamId sequence_id invalid format".to_string())?;

            StreamSequenceId::Number(seq)
        };

        Ok(StreamId {
            timestamp,
            sequence_id,
        })
    }

    pub fn to_string(&self) -> String {
        let timestamp_str = match &self.timestamp {
            StreamTimestamp::Number(num) => num.to_string(),
            StreamTimestamp::Wildcard => "*".to_string(),
        };

        let sequence_str = match &self.sequence_id {
            StreamSequenceId::Number(num) => num.to_string(),
            StreamSequenceId::Wildcard => "*".to_string(),
        };

        format!("{}-{}", timestamp_str, sequence_str)
    }

    pub fn has_no_wildcards(&self) -> bool {
        !matches!(self.timestamp, StreamTimestamp::Wildcard) &&
            !matches!(self.sequence_id, StreamSequenceId::Wildcard)
    }

    pub fn is_only_wildcard(&self) -> bool {
        matches!(self.timestamp, StreamTimestamp::Wildcard) &&
            matches!(self.sequence_id, StreamSequenceId::Wildcard)
    }

    pub fn has_sequence_wildcard(&self) -> bool {
        matches!(self.sequence_id, StreamSequenceId::Wildcard)
    }
}

pub(crate) trait StreamIdVerifier {
    fn is_new_stream_id_valid(
        &self,
        command_name: String,
        prev_stream_id: StreamId,
        new_stream_id: StreamId,
    ) -> Result<(), String> {
        // Debug output to see what's being compared
        eprintln!("Validating: prev={}-{}, new={}-{}",
            match prev_stream_id.timestamp { StreamTimestamp::Number(n) => n.to_string(), _ => "*".to_string() },
            match prev_stream_id.sequence_id { StreamSequenceId::Number(n) => n.to_string(), _ => "*".to_string() },
            match new_stream_id.timestamp { StreamTimestamp::Number(n) => n.to_string(), _ => "*".to_string() },
            match new_stream_id.sequence_id { StreamSequenceId::Number(n) => n.to_string(), _ => "*".to_string() }
        );

        if new_stream_id.has_no_wildcards() {
            // For non-wildcard stream IDs, we need to ensure the new ID is strictly greater than the previous one
            match (&prev_stream_id.timestamp, &new_stream_id.timestamp, &prev_stream_id.sequence_id, &new_stream_id.sequence_id) {
                (StreamTimestamp::Number(prev_ts), StreamTimestamp::Number(new_ts), StreamSequenceId::Number(prev_seq), StreamSequenceId::Number(new_seq)) => {
                    let is_valid = if prev_ts < new_ts {
                        // If new timestamp is greater, it's always valid regardless of sequence
                        true
                    } else if prev_ts == new_ts {
                        // If timestamps are equal, sequence must be strictly greater
                        prev_seq < new_seq
                    } else {
                        // If new timestamp is smaller, it's invalid
                        false
                    };

                    eprintln!("Comparison result: is_valid={}", is_valid);

                    if !is_valid {
                        return Err(format!(
                            "ERR The ID specified in {} is equal or smaller than the target stream top item",
                            command_name
                        ));
                    }
                },
                _ => {
                    return Err("Invalid stream ID format".to_string());
                }
            }
        }

        if new_stream_id.has_sequence_wildcard() {
            let timestamp_valid = match (&prev_stream_id.timestamp, &new_stream_id.timestamp) {
                (StreamTimestamp::Number(prev), StreamTimestamp::Number(new)) => prev <= new,
                _ => true, // Allow wildcard cases
            };

            if !timestamp_valid {
                return Err(format!(
                    "ERR The ID specified in {} is equal or smaller than the target stream top item",
                    command_name
                ));
            }
        }

        Ok(())
    }
}

impl StreamIdVerifier for Store {}