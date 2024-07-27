use bf_common_utils::shard_key::get_shard_key_with_num;
use bf_model::market_data_field::MarketDataField;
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

    let shard_key = get_shard_key_with_num(&"1.230950434", 3);
    println!("shared_key {:?}", shard_key);

    let abp = vec![3.0, 1.0, 2.0];
    let abs = vec![30.0, 10.0, 20.0];

    let (sorted_abp, adjusted_abs) = sort_price_and_adjust_size(abp, abs, true);

    println!("Sorted abp: {:?}", sorted_abp);
    println!("Adjusted abs: {:?}", adjusted_abs);

    let prize_size = vec![vec![3.0, 30.0], vec![1.0, 10.0], vec![2.0, 20.0]];
    let (sorted_abp, adjusted_abs) = sort_price(prize_size, false);

    println!("Sorted abp: {:?}", sorted_abp);
    println!("Adjusted abs: {:?}", adjusted_abs);

    let market_data_fields: HashSet<usize> = [
        MarketDataField::ExBestOffersDisp.index(),
        MarketDataField::ExAllOffers.index(),
        MarketDataField::ExMarketDef.index(),
        MarketDataField::ExTraded.index(),
        MarketDataField::ExTradedVol.index(),
        MarketDataField::ExLtp.index(),
    ]
    .iter()
    .cloned()
    .collect();

    // Demonstrate that the set contains these elements
    for field in &market_data_fields {
        println!("{:?}", field);
    }
}

fn sort_price(prize_size: Vec<Vec<f64>>, asc: bool) -> (Vec<f64>, Vec<f64>) {
    let mut prize_size = prize_size.clone();

    // Sort the vector by the first element (abp) in each inner vector
    if asc {
        prize_size.sort_by(|a, b| a[0].partial_cmp(&b[0]).unwrap());
    } else {
        prize_size.sort_by(|a, b| b[0].partial_cmp(&a[0]).unwrap());
    }

    // Separate the sorted abp and adjusted abs
    let (sorted_abp, adjusted_abs): (Vec<f64>, Vec<f64>) =
        prize_size.iter().map(|v| (v[0], v[1])).unzip();

    (sorted_abp, adjusted_abs)
}
fn sort_price_and_adjust_size(price: Vec<f64>, size: Vec<f64>, asc: bool) -> (Vec<f64>, Vec<f64>) {
    // Create a vector of tuples with (index, value) from abp
    let mut indexed_price: Vec<(usize, f64)> =
        price.iter().enumerate().map(|(i, &v)| (i, v)).collect();

    // Sort the indexed_abp vector by the value, in ascending or descending order
    if asc {
        indexed_price.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap());
    } else {
        indexed_price.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap());
    }

    // Create the sorted abp vector and adjusted abs vector
    let sorted_price: Vec<f64> = indexed_price.iter().map(|&(_, v)| v).collect();
    let adjusted_size: Vec<f64> = indexed_price.iter().map(|&(i, _)| size[i]).collect();

    (sorted_price, adjusted_size)
}

use std::collections::HashSet;

// #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
// pub enum MarketDataField {
//     ExBestOffersDisp,
//     ExBestOffers,
//     ExAllOffers,
//     ExTraded,
//     ExTradedVol,
//     ExLtp,
//     ExMarketDef,
//     SpTraded,
//     SpProjected,
// }
