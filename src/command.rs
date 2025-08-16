pub (crate) struct Command {
    pub(crate) name: String,
    pub(crate) args: Vec<String>,
}

impl Command {
    pub fn new() -> Command {
        Command {
            name: String::new(),
            args: Vec::new(),
        }
    }
}