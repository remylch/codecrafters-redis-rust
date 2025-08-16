pub trait StoreTrait {
    fn set(&mut self, key: String, value: String);
    fn get(&mut self, key: String) -> Option<String>;
}

pub(crate) struct Store {
    data: std::collections::HashMap<String, String>,
}

impl Store {
    pub fn new() -> Store {
        Store {
            data: std::collections::HashMap::new(),
        }
    }
}

impl StoreTrait for Store {
    fn set(&mut self, key: String, value: String) {
        self.data.insert(key, value);
    }

    fn get(&mut self, key: String) -> Option<String> {
        self.data.get(&key).cloned()
    }
}