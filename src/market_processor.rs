use bf_model::full_update::{getMarketCache, transform_market_cache, MarketCache};
use redis::aio::MultiplexedConnection as AsyncConnection;

use redis::{AsyncCommands, Client};
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;

use crate::local_cache::LocalCache;
use crate::merge_cache::merge_market_cache;
// use crate::retrieve_market_cache;

pub struct MarketProcessor {
    market_id: String,
    cache: Arc<Mutex<LocalCache>>,
    redis_con: Arc<Mutex<AsyncConnection>>,
    fe_con: Arc<Mutex<AsyncConnection>>,
}

impl MarketProcessor {
    pub fn new(
        market_id: String,
        cache: Arc<Mutex<LocalCache>>,
        redis_con: Arc<Mutex<AsyncConnection>>,
        fe_con: Arc<Mutex<AsyncConnection>>,
    ) -> Self {
        Self {
            market_id,
            cache,
            redis_con,
            fe_con,
        }
    }

    pub async fn process_message(&self, msg: JsonValue) {
        let mut cache = self.cache.lock().await;
        if let Some(mc_array) = msg.get("mc").and_then(JsonValue::as_array) {
            for mc_item in mc_array {
                let obj = serde_json::to_string(mc_item).unwrap();
                let market_cache = match getMarketCache(obj.clone()) {
                    Ok(mc) => mc,
                    Err(err) => {
                        println!("{}", &obj);
                        println!("Error {}", err);
                        continue;
                    }
                };
                let ref_id = format!("bf_{}", market_cache.market_id);
                if market_cache.img.is_some() && market_cache.img.unwrap() == true {
                    // Full snapshot
                    cache.insert(ref_id.clone(), market_cache.clone());
                    let output = transform_market_cache(&market_cache);
                    println!("Full {}", ref_id);
                    publish_to_redis(&mut *self.fe_con.lock().await, &ref_id, output).await;
                    continue;
                }
                // Incremental Update
                let mut snapshot = cache.get(&ref_id);
                let mut external_cached_obj = None;
                if snapshot.is_none() {
                    external_cached_obj =
                        match retrieve_market_cache(&mut *self.redis_con.lock().await, &ref_id)
                            .await
                        {
                            Some(mc) => Some(mc),
                            None => {
                                println!("TODO: Market Not Found {}", ref_id);
                                continue;
                            }
                        };
                    if let Some(ref external_cached_obj) = external_cached_obj {
                        snapshot = Some(external_cached_obj);
                    }
                }
                let mut mc = snapshot.unwrap().clone();
                merge_market_cache(&mut mc, &market_cache);
                cache.insert(ref_id.clone(), mc);
                let output = transform_market_cache(&market_cache);
                println!("Inc {}", ref_id);
                publish_to_redis(&mut *self.fe_con.lock().await, &ref_id, output).await;
            }
        }
    }
}

async fn publish_to_redis(redis: &mut AsyncConnection, market_id: &str, message: String) {
    match redis.publish::<&str, String, u32>(market_id, message).await {
        Ok(_) => log::info!("Message published to Redis topic: {}", market_id),
        Err(err) => log::error!("Failed to publish message to Redis topic: {:?}", err),
    }
}

// async fn retrieve_market_cache(redis_conn: &mut AsyncConnection, key: &str) -> Option<MarketCache> {
//     match redis_conn
//         .hget::<_, _, Option<String>>("market_cache", key)
//         .await
//     {
//         Ok(Some(serialized)) => {
//             let m = serialized;
//             println!("Data: {:?}", m);
//             match serde_json::from_str::<MarketCache>(&serialized) {
//                 Ok(market_cache) => Some(market_cache),
//                 Err(e) => {
//                     eprintln!("Error deserializing market cache: {:?}", e);
//                     eprintln!("Data: {:?}", m);
//                     None
//                 }
//             }
//         }
//         Ok(None) => {
//             eprintln!("Key not found in market cache");
//             None
//         }
//         Err(e) => {
//             eprintln!("Error retrieving market cache: {:?}", e);
//             None
//         }
//     }
// }
