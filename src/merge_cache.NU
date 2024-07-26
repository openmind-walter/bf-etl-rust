// use bf_model::full_update::read_market_cache_from_file;
// use bf_model::full_update::remove_none_values;
// use bf_model::full_update::transform_market_cache;
// use bf_model::full_update::write_market_cache_to_file;

use bf_model::full_update::LadderEntry;
use serde_json::Value;

use bf_model::full_update::MarketCache;
use bf_model::full_update::MarketDefinition;
use bf_model::full_update::RunnerCache;

fn merge_market_definition(full: &mut MarketDefinition, incremental: &MarketDefinition) {
    // Add specific fields to merge if needed
}

// https://support.developer.betfair.com/hc/en-us/articles/360004014071-How-to-I-handle-runner-changes-with-size-0
// fn update_ladder(old: &mut Vec<LadderEntry>, new: &Vec<LadderEntry>) {
//     for new_entry in new {
//         if let Some(old_entry) = old.iter_mut().find(|e| e.level == new_entry.level) {
//             // if new_entry.size == 0.0 {
//             //     // Remove the level by setting size to 0
//             //     old_entry.size = 0.0;
//             // } else {
//             // Update the entry
//             old_entry.price = new_entry.price;
//             old_entry.size = new_entry.size;
//             // }
//         } else {
//             // Add new entry
//             old.push(new_entry.clone());
//         }
//     }

//     // Remove entries with size 0
//     old.retain(|entry| entry.size != 0.0);
// }

fn update_ladder(old: &mut Vec<LadderEntry>, new: &Vec<LadderEntry>) {
    let sentinel_value = LadderEntry {
        level: -1,
        price: 0.0,
        size: 0.0,
    };
    for new_entry in new {
        let level = new_entry.level as usize; // Level index

        // Ensure the old vector has enough capacity
        if old.len() <= level {
            old.resize(level + 1, sentinel_value.clone());
        }
        old[level] = new_entry.clone();
    }
    old.retain(|entry| entry.size != 0.0);
}

// fn update_ladder_vec_nu(old: &mut Vec<Vec<f64>>, new: &Vec<Vec<f64>>) {
//     let sentinel_value = vec![-1.0, -1.0, 0.0];
//     for new_entry in new {
//         let level = new_entry[0] as usize; // Level index
//         let price = new_entry[1]; // Price
//         let size = new_entry[2]; // Size

//         // Ensure the old vector has enough capacity
//         if old.len() <= level {
//             old.resize(level + 1, sentinel_value.clone());
//         }

//         // // old.insert(index, element)
//         // if size == 0.0 {
//         //     // Remove the level by setting it to None
//         //     old[level] = sentinel_value.clone();
//         // } else {
//         // Update the level with price and size
//         old[level] = vec![new_entry[0], price, size];
//         // }
//     }

fn update_ladder_vec(old: &mut Vec<Vec<f64>>, new: &Vec<Vec<f64>>) {
    let sentinel_value = vec![-1.0, -1.0, 0.0];
    for new_entry in new {
        let level = new_entry[0] as usize; // Level index
        let price = new_entry[1]; // Price
        let size = new_entry[2]; // Size

        // Ensure the old vector has enough capacity
        if old.len() <= level {
            old.resize(level + 1, sentinel_value.clone());
        }
        old[level] = vec![new_entry[0], price, size];
    }

    old.retain(|entry| entry[2] != 0.0);
    // Update the index
    for (index, entry) in old.iter_mut().enumerate() {
        entry[0] = index as f64;
    }
}

fn update_price(old: &mut Vec<Vec<f64>>, new: &Vec<Vec<f64>>) {
    for new_entry in new {
        let key = new_entry[0];
        let value = new_entry[1];

        if value == 0.0 {
            old.retain(|old_entry| old_entry[0] != key);
        } else {
            if let Some(old_entry) = old.iter_mut().find(|old_entry| old_entry[0] == key) {
                old_entry[1] = value;
            } else {
                // println!("ADDING {:#?}", vec![key, value]);
                old.push(vec![key, value]);
            }
        }
    }
}

fn merge_runner_cache(full: &mut RunnerCache, incremental: &RunnerCache) {
    if let Some(atb) = &incremental.available_to_back {
        if let Some(full_atb) = &mut full.available_to_back {
            update_price(full_atb, atb);
        } else {
            full.available_to_back = Some(atb.clone());
        }
    }
    if let Some(atl) = &incremental.available_to_lay {
        if let Some(full_atl) = &mut full.available_to_lay {
            update_price(full_atl, atl);
        } else {
            full.available_to_lay = Some(atl.clone());
        }
    }
    if let Some(trd) = &incremental.trd {
        full.trd = Some(trd.clone());
    }
    if let Some(spl) = &incremental.spl {
        full.spl = Some(spl.clone());
    }
    if let Some(batb) = &incremental.best_available_to_back {
        if let Some(full_batb) = &mut full.best_available_to_back {
            update_ladder_vec(full_batb, batb);
            // full.best_available_to_back = Some(full_batb.clone());
        } else {
            full.best_available_to_back = Some(batb.clone());
        }
        // println!(
        //     "{} NEW BATB {:#?}",
        //     incremental.runner_id, full.best_available_to_back
        // );
    }
    if let Some(batl) = &incremental.best_available_to_lay {
        if let Some(full_batl) = &mut full.best_available_to_lay {
            update_ladder_vec(full_batl, batl);
            // full.best_available_to_lay = Some(full_batl.clone());
        } else {
            // If full.available_to_lay is None, initialize it
            full.best_available_to_lay = Some(batl.clone());
        }
        // println!(
        //     "{} NEW BATL {:#?}",
        //     incremental.runner_id, full.best_available_to_lay
        // );
    }
    if let Some(bdatb) = &incremental.best_display_available_to_back {
        if let Some(full_bdatb) = &mut full.best_display_available_to_back {
            update_ladder_vec(full_bdatb, bdatb);
            // full.best_display_available_to_back = Some(full_bdatb.clone());
        } else {
            // If full.available_to_lay is None, initialize it
            full.best_display_available_to_back = Some(bdatb.clone());
        }
        // println!("NEW BDATB {:#?}", full.best_display_available_to_back);
    }
    if let Some(bdatl) = &incremental.best_display_available_to_lay {
        if let Some(full_bdatl) = &mut full.best_display_available_to_lay {
            update_ladder_vec(full_bdatl, bdatl);
            // full.best_display_available_to_lay = Some(full_bdatl.clone());
        } else {
            // If full.available_to_lay is None, initialize it
            full.best_display_available_to_lay = Some(bdatl.clone());
        }
        // println!(
        //     "{} NEW BDATL {:#?}",
        //     incremental.runner_id, full.best_display_available_to_lay
        // );
    }
    if let Some(spn) = &incremental.spn {
        full.spn = Some(*spn);
    }
    if let Some(spf) = &incremental.spf {
        full.spf = Some(*spf);
    }
    if let Some(ltp) = &incremental.ltp {
        full.ltp = Some(*ltp);
    }
    if let Some(tv) = &incremental.tv {
        full.tv = Some(*tv);
    }
}

pub fn merge_market_cache(full: &mut MarketCache, incremental: &MarketCache) -> MarketCache {
    if let Some(market_definition) = &incremental.market_definition {
        if let Some(full_market_definition) = &mut full.market_definition {
            merge_market_definition(full_market_definition, market_definition);
        } else {
            full.market_definition = Some(market_definition.clone());
        }
    }

    if let Some(runner_cache) = &incremental.runner_cache {
        if let Some(full_runner_cache) = &mut full.runner_cache {
            for incremental_runner in runner_cache {
                if let Some(full_runner) = full_runner_cache
                    .iter_mut()
                    .find(|r| r.runner_id == incremental_runner.runner_id)
                {
                    merge_runner_cache(full_runner, incremental_runner);
                } else {
                    full_runner_cache.push(incremental_runner.clone());
                }
            }
        } else {
            full.runner_cache = Some(runner_cache.clone());
        }

        if let Some(img) = &incremental.img {
            full.img = Some(*img);
        }

        if let Some(tv) = &incremental.tv {
            full.tv = Some(*tv);
        }
    }
    full.clone()
}

fn preprocess_json(json_str: &str) -> String {
    let json_value: Value = serde_json::from_str(json_str).unwrap();
    let json_str = json_value.to_string();
    json_str
        .replace("\"NaN\"", "null")
        .replace("\"Infinity\"", "null")
        .replace("\"-Infinity\"", "null")
}

// #[derive(Serialize, Debug, Clone)]
// struct LadderOutput {
//     size: f64,
//     index: i32,
// }

// fn format_ladder(f: &Option<Vec<Vec<f64>>>) -> Option<HashMap<String, LadderOutput>> {
//     let mut map: HashMap<String, LadderOutput> = HashMap::new();
//     if let Some(f) = f {
//         if !f.is_empty() {
//             for entry in f {
//                 let index = entry[0] as i32;
//                 let price = entry[1];
//                 let size = entry[2];
//                 map.insert(price.to_string(), LadderOutput { size, index });
//             }
//         }
//         return Some(map);
//     }
//     None
// }

// fn format_price_points(f: &Option<Vec<Vec<f64>>>) -> Option<HashMap<String, f64>> {
//     if let Some(f) = f {
//         if !f.is_empty() {
//             let mut map: HashMap<String, f64> = HashMap::new();
//             for entry in f {
//                 let price = format!("{}", entry[0]);
//                 let size = entry[1];
//                 map.insert(price, size);
//             }
//             return Some(map);
//         }
//     }
//     None
// }

// #[derive(Serialize, Debug)]
// struct Output {
//     id: i64,
//     #[serde(skip_serializing_if = "Option::is_none")]
//     atb: Option<HashMap<String, f64>>,
//     #[serde(skip_serializing_if = "Option::is_none")]
//     atl: Option<HashMap<String, f64>>,
//     #[serde(skip_serializing_if = "Option::is_none")]
//     batb: Option<HashMap<String, LadderOutput>>,
//     // #[serde(skip_serializing_if = "Option::is_none")]
//     // batl: Option<HashMap<String, LadderOutput>>,
//     #[serde(skip_serializing_if = "Option::is_none")]
//     bdatb: Option<HashMap<String, LadderOutput>>,
//     #[serde(skip_serializing_if = "Option::is_none")]
//     bdatl: Option<HashMap<String, LadderOutput>>,
//     #[serde(skip_serializing_if = "Option::is_none")]
//     pub trd: Option<HashMap<String, f64>>,
//     #[serde(skip_serializing_if = "Option::is_none")]
//     pub spl: Option<HashMap<String, f64>>,
//     #[serde(skip_serializing_if = "Option::is_none")]
//     pub spn: Option<f64>,
//     #[serde(skip_serializing_if = "Option::is_none")]
//     pub spf: Option<f64>,
//     #[serde(skip_serializing_if = "Option::is_none")]
//     pub ltp: Option<f64>,
//     #[serde(skip_serializing_if = "Option::is_none")]
//     pub tv: Option<f64>,
// }

// pub fn transform_market_cache(market_cache: &MarketCache) -> String {
//     let mut output_map: HashMap<String, Output> = HashMap::new();
//     if let Some(runners) = &market_cache.runner_cache {
//         for runner in runners {
//             // Create a HashMap to store the `atb` values
//             let spl = format_price_points(&runner.spl);
//             let trd = format_price_points(&runner.trd);
//             let atb = format_price_points(&runner.available_to_back);
//             let atl = format_price_points(&runner.available_to_lay);
//             let batb = format_ladder(&runner.best_available_to_back);
//             println!("{:#?}", &runner.best_available_to_lay);
//             // let batl = format_ladder(&runner.best_available_to_lay);
//             let bdatb = format_ladder(&runner.best_display_available_to_back);
//             let bdatl = format_ladder(&runner.best_display_available_to_lay);

//             let spn = runner.spn;
//             let spf = runner.spf;
//             let ltp = runner.ltp;
//             let tv = runner.tv;

//             // Create an `Output` struct for the runner
//             let output_runner = Output {
//                 id: runner.runner_id,
//                 atb,
//                 atl,
//                 batb,
//                 // batl,
//                 bdatb,
//                 bdatl,
//                 trd,
//                 spl,
//                 spn,
//                 spf,
//                 ltp,
//                 tv,
//             };

//             // Insert the `Output` struct into the output HashMap
//             output_map.insert(runner.runner_id.to_string(), output_runner);
//         }
//     }
//     serde_json::to_string(&output_map).unwrap()
// }

// fn main() {
//     let full_cache = "/tmp/bf/bf_1.230792488_1";
//     let inc_cache = "/tmp/bf/bf_1.230792488_28";

//     let full_cache = "/tmp/bf/bf_1.230792488_1";
//     let inc_cache = "/tmp/bf/bf_1.230792488_2";

//     // let full_cache = "old.json";
//     // let inc_cache = "inc.json";
//     println!("Full Cache File {}", full_cache);
//     let f_data = read_market_cache_from_file(full_cache).unwrap();
//     println!("Inc Cache File {}", inc_cache);
//     let i_data = read_market_cache_from_file(inc_cache).unwrap();
//     // println!("full {}", f_data);
//     // println!("inc  {}", i_data);
//     let mut full_cache = f_data;

//     let mut mc = full_cache.clone();
//     remove_none_values(&mut mc);
//     println!("Full {}", serde_json::to_string(&mc).unwrap());

//     let inc_cache = i_data;
//     merge_market_cache(&mut full_cache, &inc_cache);

//     mc = full_cache.clone();
//     remove_none_values(&mut mc);
//     println!();
//     println!("Updated {}", serde_json::to_string(&mc).unwrap());
//     let _ = write_market_cache_to_file(&mc, "updated.json");

//     mc = inc_cache.clone();
//     remove_none_values(&mut mc);
//     println!();
//     println!("Inc {}", serde_json::to_string(&mc).unwrap());

//     let output = transform_market_cache(&full_cache);
//     println!("Output {}", output);
// }

// json_diff_ng file /tmp/bf/bf_1.230792488_1 updated.json
