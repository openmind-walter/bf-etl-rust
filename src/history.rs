use std::collections::HashMap;

pub struct History {
    pub group: HashMap<String, Vec<String>>,
}

pub enum PrintMode {
    ByKey(String),
    ByEntries(usize),
}

impl History {
    pub fn new() -> Self {
        Self {
            group: HashMap::new(),
        }
    }

    pub fn create_history(&mut self, key: String, raw: String) {
        if !self.group.contains_key(&key) {
            self.group.insert(key, vec![raw]);
        } else {
            // Get a mutable reference to the vector
            if let Some(v) = self.group.get_mut(&key) {
                v.push(raw);
            }
        }
    }

    pub fn print_group(&self, mode: PrintMode) {
        match mode {
            PrintMode::ByKey(key) => {
                if let Some(entries) = self.group.get(&key) {
                    println!("Entries for key '{}':", key);
                    for entry in entries {
                        println!("{}", entry);
                    }
                } else {
                    println!("No entries found for key '{}'", key);
                }
            }
            PrintMode::ByEntries(num) => {
                println!("Printing first {} entries:", num);
                for (key, entries) in self.group.iter().take(num) {
                    println!("Key: {}", key);
                    for entry in entries {
                        println!("  {}", entry);
                    }
                }
            }
        }
    }
}
