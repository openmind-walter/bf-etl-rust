pub mod local_cache;
// pub mod sync_cache_to_memcached;
pub mod sync_cache_to_redis;

use async_std::stream;
use bf_common_utils::merge_market_change::{self, merge_market_change};
use bf_common_utils::retrieve_market_change;
use bf_common_utils::shard_key::{get_shard_hash, get_shard_stream_for};
use bf_model::full_update::{getMarketChange, transform_market_change, MarketChange};
use ctrlc;
use dotenv::dotenv;
// use memcache::Client as MemcachedClient;
use redis::aio::MultiplexedConnection;
use redis::streams::{StreamId, StreamKey, StreamReadReply};
use redis::{AsyncCommands, Client as RedisClient, Commands, Connection, RedisResult};
use redis_publisher::RedisPublisher;
use serde::ser;
use serde_json::{Serializer, Value as JsonValue};
use std::env;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tokio::signal;
use tokio::sync::{Mutex, Notify};

pub mod redis_publisher;
use bf_common_utils::retrieve_market_change::retrieve_market_change;
use local_cache::{LocalCache, PrintMode};
// use sync_cache_to_memcached::sync_cache_to_memcached;
use sync_cache_to_redis::sync_cache_to_redis;

#[tokio::main]
async fn main() {
    dotenv().ok();
    env_logger::init();

    let redis_be_url = env::var("REDIS_BE_URL").expect("REDIS_BE_URL not set");
    let redis_fe_url = env::var("REDIS_FE_URL").expect("REDIS_FE_URL not set");
    let n_shards = env::var("N_SHARDS")
        .unwrap_or_else(|_| "1".to_string())
        .parse::<usize>()
        .expect("Invalid number of shards");
    println!("Number of shards: {}", n_shards);

    let shard = env::var("SHARD_NUMBER")
        .unwrap_or_else(|_| "0".to_string())
        .parse::<usize>()
        .expect("Invalid shard number");
    println!("shard: #{}", shard);

    let stream_key = get_shard_stream_for(shard);
    println!("Stream Name {}", stream_key);
    let redis_be = RedisClient::open(redis_be_url).expect("Invalid Redis BE URL");
    let redis_fe = RedisClient::open(redis_fe_url).expect("Invalid Redis FE URL");
    // let memcached_server = env::var("MEMCACHED_SERVER").expect("MEMCACHED_SERVER not set");
    // let memcached =
    //     MemcachedClient::connect(&*memcached_server).expect("Failed to connect to Memcached");
    // let memcached_cloned = memcached.clone();

    let redis_be_cloned = redis_be.clone();

    let local_cache = Arc::new(Mutex::new(LocalCache::new(5000)));
    let local_cache_clone = Arc::clone(&local_cache);
    // Create the notify instance for graceful shutdown
    let notify = Arc::new(Notify::new());

    // Clone necessary references for the sync task
    let notify_clone = notify.clone();
    let sync_task = tokio::spawn(async move {
        sync_cache_to_redis(local_cache_clone, redis_be_cloned, notify_clone).await;
    });
    // Listen for the Ctrl+C signal and notify for shutdown
    // tokio::spawn({
    //     let notify_clone = notify.clone();
    //     async move {
    //         signal::ctrl_c().await.expect("Failed to listen for Ctrl+C");
    //         println!("Ctrl+C received, notifying for shutdown...");
    //         notify_clone.notify_one();
    //     }
    // });

    read_from_stream(
        &stream_key,
        redis_be,
        redis_fe,
        local_cache,
        n_shards,
        shard,
    )
    .await;

    // Wait for the sync task to complete
    sync_task.await.expect("Sync task failed");

    println!("Main program exiting...");
}

async fn read_from_stream(
    stream_key: &str,
    redis_be: RedisClient,
    redis_fe: RedisClient,
    local_cache: Arc<Mutex<LocalCache>>,
    n_shards: usize,
    shard: usize,
) {
    println!("Connecting to BE");
    let mut con_be = redis_be
        .get_multiplexed_async_connection()
        // .get_connection()
        .await
        .expect("Failed to connect to Redis BE");
    // let mut con_be = redis_be
    //     .get_connection()
    //     // .get_multiplexed_async_connection()
    //     // .await
    //     .expect("Failed to connect to Redis BE");
    let con_fe = redis_fe
        .get_multiplexed_async_connection()
        // .get_connection()
        .await
        .expect("Failed to connect to Redis FE");
    let redis_fe_con = Arc::new(Mutex::new(con_fe));
    let redis_publisher = RedisPublisher::new(redis_fe_con, redis_fe, n_shards, shard);

    // Stream details
    // let group_name = "tgrp";
    // let consumer_name = "consumer1";

    // let created: Result<(), _> = con_be
    //     .xgroup_create_mkstream(stream_key, group_name, "0-0")
    //     .await;
    // if let Err(e) = created {
    //     println!("Group already exists: {e:?}")
    // }

    let mut last_id = "0".to_string();

    println!("Reading from Stream {}", &stream_key);

    let mut n_msg = 100;
    loop {
        match con_be
            .xread_options(
                &[stream_key],
                &[last_id.clone()],
                &redis::streams::StreamReadOptions::default()
                    .count(n_msg)
                    .block(5000), //.group(group_name, consumer_name),
            )
            .await
        {
            Ok(result) => {
                let msgs = handle_stream_result(
                    result,
                    &mut last_id,
                    &mut con_be,
                    local_cache.clone(),
                    &stream_key,
                    // &group_name, or
                    redis_publisher.clone(), // &consumer_name,
                    n_shards,
                )
                .await;
                // if n_msg >= 50 && n_msg < 100 && msgs == n_msg {
                //     n_msg = (n_msg as f32 * 1.20) as usize;
                //     if n_msg > 100 {
                //         n_msg = 100;
                //     }
                // } else if n_msg > 50 && msgs < n_msg {
                //     n_msg = (n_msg as f32 * 0.90) as usize;
                //     if n_msg < 50 {
                //         n_msg = 50;
                //     }
                // }
            }
            Err(err) => {
                log::error!("Error reading from stream: {:?}", err);
                panic!("Redis Error")
            }
        }
        // println!("looping...");
        // // sync_cache(local_cache.clone(), redis_be).await;
        // let cache = local_cache.lock().await;
        // // cache.print_group(PrintMode::ByKey("bf_1.230826130".to_string()));
        // for (key, entries) in cache.group.iter() {
        //     println!("Key: {} {}", key, entries.len());
        //     let mut i: i32 = 0;
        //     let mut market_snapshot = None;
        //     for entry in entries {
        //         i = i + 1;
        //         let fname = format!("/tmp/bf/{}_{}", key, i);
        //         if i == 1 {
        //             market_snapshot = Some(entry.clone());
        //             write_market_change_to_file(&entry, &fname);
        //             // let output = transform_market_change(&market_snapshot.clone().unwrap());
        //             // // println!("Output {}", output);
        //             continue;
        //         }
        //         write_market_change_to_file(&entry, &fname);
        //         if let Some(snapshot) = &mut market_snapshot {
        //             // Merge the current entry into the existing snapshot
        //             merge_market_change(snapshot, &entry);
        //             market_snapshot = Some(snapshot.clone());
        //         }
        //         let fname = format!("/tmp/bf/{}_{}_merged", key, i);
        //         write_market_change_to_file(&market_snapshot.clone().unwrap(), &fname);
        //         // let snapshot = merge_market_change(&mut market_snapshot.unwrap().clone(), &entry);
        //         // market_snapshot = Some(snapshot.clone());
        //         // println!("Writtend {}", fname);
        //         // println!("  {}", entry);
        //     }
        // }

        // break;
    }
}

async fn handle_stream_result(
    result: StreamReadReply,
    last_id: &mut String,
    con_be: &mut MultiplexedConnection,
    local_cache: Arc<Mutex<LocalCache>>,
    stream_key: &str,
    // group_name: &str,
    redis_publisher: RedisPublisher,
    n_shards: usize,
    // consumer_name: &str,
) -> usize {
    let mut n_msg = 0;
    for stream in result.keys {
        n_msg = stream.ids.len();
        println!("# msg {} {}", stream.key, n_msg);
        let s_ids = stream.ids.clone();

        for message in stream.ids {
            *last_id = message.id.clone();
            if let Some(redis::Value::Data(data)) = message.map.get("data") {
                if let Ok(json_str) = std::str::from_utf8(data) {
                    if let Ok(market_change) = serde_json::from_str::<MarketChange>(json_str) {
                        // if let Ok(msg) = serde_json::from_str::<JsonValue>(json_str) {
                        //     if msg.get("op").and_then(JsonValue::as_str).unwrap_or("") == "mcm" {
                        process_mc(
                            market_change,
                            con_be,
                            local_cache.clone(),
                            redis_publisher.clone(),
                            n_shards,
                        )
                        .await;
                    }
                    //     }
                    // }
                }
            }

            let id_strs: Vec<&String> = s_ids.iter().map(|StreamId { id, map: _ }| id).collect();
            // let _ = con_be
            //     .xack::<&str, &str, &std::string::String, String>(stream_key, group_name, &id_strs);
            // .await;
            let _ = con_be
                .xdel::<&str, &std::string::String, String>(stream_key, &id_strs)
                .await;
            // .await;
        }
        return n_msg;
    }

    // async fn process_mc(
    //     msg: JsonValue,
    //     con_be: &mut MultiplexedConnection,
    //     local_cache: Arc<Mutex<LocalCache>>,
    //     redis_publisher: RedisPublisher,
    //     n_shards: usize,
    // ) {
    //     let mut cache = local_cache.lock().await;
    //     if let Some(mc_array) = msg.get("mc").and_then(JsonValue::as_array) {
    //         for mc_item in mc_array {
    //             let obj = serde_json::to_string(mc_item).unwrap();
    //             let market_change = match getMarketChange(obj.clone()) {
    //                 Ok(mc) => mc,
    //                 Err(err) => {
    //                     println!("{}", &obj);
    //                     println!("Error {}", err);
    //                     continue;
    //                 }
    //             };
    //             let ref_id = format!("bf_{}", market_change.market_id);
    //             // if ref_id != "bf_1.230805213" {
    //             //     continue;
    //             // }
    //             // cache.createHistory(ref_id.clone(), market_change.clone());
    //             if market_change.img.is_none() == false && market_change.img.unwrap() == true {
    //                 // Full snapshot
    //                 cache.insert(ref_id.clone(), market_change.clone());
    //                 // cache.delete(&ref_id.clone()); // Remove from local cache
    //                 // Store it in Redis
    //                 let redis_hash_key = get_shard_hash(&ref_id, n_shards);
    //                 let serialized = format!("{}", market_change);
    //                 let _: redis::RedisResult<()> =
    //                     con_be.hset(redis_hash_key, &ref_id, serialized).await;

    //                 let output = transform_market_change(&market_change);
    //                 // let f_output = format!("{}", output);
    //                 println!("Full {}", ref_id);
    //                 // println!("FullRaw {}", obj);
    //                 redis_publisher.publish(ref_id.clone(), output).await;
    //                 // panic!("Done.");
    //                 // publish_to_redis(con_fe, &ref_id, output).await;
    //                 continue;
    //             }
    //             // Incremental Update
    //             let mut snapshot = cache.get(&ref_id);
    //             let mut external_cached_obj = None;
    //             if snapshot.is_none() {
    //                 external_cached_obj = match retrieve_market_change(con_be, &ref_id, n_shards).await {
    //                     Some(mc) => Some(mc),
    //                     None => {
    //                         println!("TODO: Market Not Found {}", ref_id);
    //                         // eprintln!("Error retrieving market cache: {:?}", ;
    //                         continue;
    //                     }
    //                 };
    //                 // external_cached_obj = retrieve_market_change(redis_con, &ref_id).await.unwrap();
    //                 if external_cached_obj.is_none() {
    //                     //This should never happen
    //                     println!("TODO: Market Not Found {}", ref_id);
    //                     continue;
    //                 } else {
    //                     if let Some(ref external_cached_obj) = external_cached_obj {
    //                         snapshot = Some(external_cached_obj);
    //                     }
    //                 }
    //             }
    //             let mut mc = snapshot.unwrap().clone();
    //             merge_market_change(&mut mc, &market_change);
    //             let mc_clone = mc.clone();
    //             cache.insert(ref_id.clone(), mc);
    //             let output = transform_market_change(&mc_clone);
    //             // let f_output = format!("{}", output);
    //             // println!("{}", f_output);
    //             // if (f_output.len() > 0) {
    //             //     panic!("Done.")
    //             // }
    //             // println!("Inc {}", ref_id);
    //             redis_publisher.publish(ref_id.clone(), output).await;
    //             // publish_to_redis(con_fe, &ref_id, output).await;
    //         }
    //     }
    // }

    async fn process_mc(
        market_change: MarketChange,
        con_be: &mut MultiplexedConnection,
        local_cache: Arc<Mutex<LocalCache>>,
        redis_publisher: RedisPublisher,
        n_shards: usize,
    ) {
        let mut cache = local_cache.lock().await;
        let ref_id = format!("bf_{}", market_change.market_id);
        //        println!("market_id {}{:?}", ref_id, market_change.img);
        if market_change.img.is_none() == false && market_change.img.unwrap() == true {
            // Full snapshot
            cache.insert(ref_id.clone(), market_change.clone());
            // cache.delete(&ref_id.clone()); // Remove from local cache
            // Store it in Redis
            let redis_hash_key = get_shard_hash(&ref_id, n_shards);
            let serialized = format!("{}", market_change);
            let _: redis::RedisResult<()> = con_be.hset(redis_hash_key, &ref_id, serialized).await;

            let output = transform_market_change(&market_change);
            // let f_output = format!("{}", output);
            println!("Full {}", ref_id);
            // println!("FullRaw {}", obj);
            redis_publisher.publish(ref_id.clone(), output).await;
            return;
        }
        // Incremental Update
        let mut snapshot = cache.get(&ref_id);
        let mut external_cached_obj = None;
        if snapshot.is_none() {
            external_cached_obj = match retrieve_market_change(con_be, &ref_id, n_shards).await {
                Some(mc) => Some(mc),
                None => {
                    println!("TODO: Market Not Found {}", ref_id);
                    // eprintln!("Error retrieving market cache: {:?}", ;
                    return;
                }
            };
            // external_cached_obj = retrieve_market_change(redis_con, &ref_id).await.unwrap();
            if external_cached_obj.is_none() {
                //This should never happen
                println!("TODO: Market Not Found {}", ref_id);
                return;
            }
            if let Some(ref external_cached_obj) = external_cached_obj {
                snapshot = Some(external_cached_obj);
            }
        }
        let mut mc = snapshot.unwrap().clone();
        merge_market_change(&mut mc, &market_change);
        let mc_clone = mc.clone();
        cache.insert(ref_id.clone(), mc);
        let output = transform_market_change(&mc_clone);
        // let f_output = format!("{}", output);
        // println!("{}", f_output);
        // if (f_output.len() > 0) {
        //     panic!("Done.")
        // }
        // println!("Inc {}", ref_id);
        redis_publisher.publish(ref_id.clone(), output).await;
        // publish_to_redis(con_fe, &ref_id, output).await;
    }
    n_msg
}
