pub struct Operator {
    pub symbol: char,
}

pub trait ValidSymbol {
    fn is_valid_symbol(symbol: char) -> bool;
}

impl Operator {
    pub fn new(symbol: char) -> Self {
        Self { symbol }
    }
}

