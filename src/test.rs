use bf_model::shard_key::get_shard_key;
fn update_ladder(old: &mut Vec<Option<(f64, f64)>>, new: &Vec<Vec<f64>>) {
    for new_entry in new {
        let level = new_entry[0] as usize; // Level index
        let price = new_entry[1]; // Price
        let size = new_entry[2]; // Size

        // Ensure the old vector has enough capacity
        if old.len() <= level {
            old.resize(level + 1, None);
        }

        if size == 0.0 {
            // Remove the level by setting it to None
            old[level] = None;
        } else {
            // Update the level with price and size
            old[level] = Some((price, size));
        }
    }

    old.retain(|entry| entry.is_some());
}

fn main() {
    // Initial old vector with 3 elements
    let mut old = vec![Some((1.7, 0.09)), Some((4.8, 0.07)), Some((2.8, 0.1))];

    // New vector with 5 elements, no removals
    let new = vec![
        vec![0.0, 1.5, 0.08], // [level, price, size] -> Update level 0
        vec![1.0, 4.6, 0.0],  // [level, price, size] -> Update level 1
        vec![2.0, 2.5, 0.1],  // [level, price, size] -> Update level 2
        vec![3.0, 3.5, 0.07], // [level, price, size] -> Add level 3
        vec![4.0, 4.5, 0.06], // [level, price, size] -> Add level 4
    ];
    println!("{:?}", old);
    println!("{:?}", new);

    update_ladder(&mut old, &new);

    // Print the updated old vector
    println!("{:?}", old);

    let shard_key = get_shard_key(&"1.230950434");
    println!("shared_key {:?}", shard_key);
}
