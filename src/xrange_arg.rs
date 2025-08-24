use crate::operator::{Operator, ValidSymbol};
use crate::stream_id::{StreamId, StreamSequenceId, StreamTimestamp};

const XRANGE_SYMBOLS: [char; 2] = ['-', '+'];

pub(crate) enum XRangeArg {
    StreamId(StreamId),
    Operator(Operator),
}

impl ValidSymbol for XRangeArg {
    fn is_valid_symbol(symbol: char) -> bool {
        XRANGE_SYMBOLS.contains(&symbol)
    }
}

impl XRangeArg {
    pub fn new(input: String) -> Result<Self, String> {
        if input.len() == 1 && Self::is_valid_symbol(input.chars().next().unwrap()) {
            Ok(XRangeArg::Operator(Operator::new(
                input.chars().next().unwrap(),
            )))
        } else {
            StreamId::new(input, "XRANGE".to_string()).map(XRangeArg::StreamId)
        }
    }

    pub fn to_stream_id(&self) -> Option<StreamId> {
        match self {
            XRangeArg::StreamId(stream_id) => Some(stream_id.clone()),
            XRangeArg::Operator(operator) => match operator.symbol {
                '-' => Some(StreamId {
                    timestamp: StreamTimestamp::Wildcard,
                    sequence_id: StreamSequenceId::Wildcard,
                }),
                '+' => Some(StreamId {
                    timestamp: StreamTimestamp::Wildcard,
                    sequence_id: StreamSequenceId::Wildcard,
                }),
                _ => None,
            },
        }
    }
}
