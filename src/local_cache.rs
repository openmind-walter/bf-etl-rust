use std::collections::{HashMap, HashSet, VecDeque};

use bf_model::full_update::MarketChange;

pub struct LocalCache {
    pub cache: HashMap<String, MarketChange>,
    pub order: VecDeque<String>,
    pub modified_keys: HashSet<String>,
    pub pending_removal: VecDeque<String>,
    pub capacity: usize,
    pub group: HashMap<String, Vec<MarketChange>>,
}

pub enum PrintMode {
    ByKey(String),
    ByEntries(usize),
    ListKeys(),
}

impl LocalCache {
    pub fn new(capacity: usize) -> Self {
        LocalCache {
            cache: HashMap::new(),
            order: VecDeque::new(),
            modified_keys: HashSet::new(),
            pending_removal: VecDeque::new(),
            capacity,
            group: HashMap::new(),
        }
    }

    pub fn get(&self, key: &str) -> Option<&MarketChange> {
        self.cache.get(key)
    }
    pub fn delete(&mut self, key: &str) {
        self.cache.remove_entry(key);
        self.modified_keys.remove(key);
    }

    pub fn laod_all_modified_keys(&mut self) {
        self.modified_keys.extend(self.cache.keys().cloned());
    }

    pub fn insert(&mut self, key: String, value: MarketChange) {
        if self.cache.contains_key(&key) {
            self.cache.remove(&key.clone());
            self.cache.insert(key.clone(), value);
            self.order.retain(|x| x != &key);
        } else {
            if self.cache.len() == self.capacity {
                if let Some(old_key) = self.order.pop_front() {
                    self.pending_removal.push_back(old_key);
                }
            }
            self.cache.insert(key.clone(), value);
        }
        self.order.push_back(key.clone());
        self.modified_keys.insert(key);
    }

    // pub fn createHistory(&mut self, key: String, raw: MarketChange) {
    //     if self.group.contains_key(&key) == false {
    //         self.group.insert(key, vec![raw]);
    //         return;
    //     }
    //     let v = self.group.get_mut(&key);
    //     if let Some(v_obj) = v {
    //         v_obj.push(raw)
    //     }
    // }
    // pub fn remove_synced_key(&mut self, key: &str) {
    //     if let Some(pos) = self.pending_removal.iter().position(|x| x == key) {
    //         self.pending_removal.remove(pos);
    //         self.cache.remove(key);
    //     }
    // }

    pub fn entries(&self) -> impl Iterator<Item = (&String, &MarketChange)> {
        self.cache.iter()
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
            PrintMode::ListKeys() => {
                for (key, entries) in self.group.iter() {
                    println!("Key: {} {}", key, entries.len());
                    // for entry in entries {
                    //     println!("  {}", entry);
                    // }
                }
            }
        }
    }
}
