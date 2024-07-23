use std::fmt;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
struct LadderEntry {
    level: usize,
    price: f64,
    size: f64,
}

impl fmt::Display for LadderEntry {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "[{}, {}, {}]", self.level, self.price, self.size)
        // write!(f, "{}", serde_json::to_string(&self).unwrap())
    }
}

fn main() {
    let entries = vec![
        LadderEntry {
            level: 0,
            price: 200.0,
            size: 1.06,
        },
        LadderEntry {
            level: 5,
            price: 1.63,
            size: 5.15,
        },
    ];

    let bdatb = format!(
        "\"bdatb\":[{}]",
        entries
            .iter()
            .map(|entry| entry.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    );

    println!("{}", bdatb); // Output: "bdatb":[{0, 200.0, 1.06}, {5, 1.63, 5.15}]
}
