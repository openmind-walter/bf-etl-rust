pub mod local_cache;
// pub mod sync_cache_to_memcached;
pub mod sync_cache_to_redis;
use bf_common_utils::merge_market_change::merge_market_change;
use bf_common_utils::shard_key::{get_shard_hash, get_shard_stream_for};
use bf_model::full_update::{transform_market_change, MarketChange};
use ctrlc;
use deadpool_redis::redis::aio::MultiplexedConnection as PoolRedisConnection;
// use deadpool_redis::redis::AsyncCommands;
// use deadpool_redis::Runtime;
use dotenv::dotenv;
use futures::stream::FuturesUnordered;
use futures::StreamExt;
// use memcache::Client as MemcachedClient;
use redis::aio::MultiplexedConnection;
use redis::streams::{StreamId, StreamReadReply};
use redis::{Client as RedisClient, Commands};
use redis_publisher::RedisPublisher;
use std::env;
use std::process::exit;
use std::sync::Arc;
use tokio::sync::{Mutex, Notify};
use tokio::task::JoinHandle;
pub mod redis_publisher;
use bf_common_utils::retrieve_market_change::{
    retrieve_market_change, retrieve_market_change_pooled,
};
use local_cache::LocalCache;
// use sync_cache_to_memcached::sync_cache_to_memcached;
use deadpool_redis::{
    redis::{cmd, AsyncCommands, FromRedisValue},
    Config as RedisConfig, Connection, Pool, PoolConfig, Runtime,
};
use tokio::time::{sleep, Duration as TokioDuration};

use sync_cache_to_redis::sync_cache_to_redis;
#[tokio::main]
async fn main() {
    dotenv().ok();
    // env_logger::init();

    let redis_be_url = env::var("REDIS_STREAMS_URL").expect("REDIS_BE_URL not set");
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
    let redis_be_cloned_1 = redis_be.clone();

    let local_cache = Arc::new(Mutex::new(LocalCache::new(5000)));
    let local_cache_clone = Arc::clone(&local_cache);
    // Create the notify instance for graceful shutdown
    let notify = Arc::new(Notify::new());
    tokio::spawn(async move {
        let _ = subscribe_to_redis_topics(redis_be_cloned_1).await;
    });

    // Clone necessary references for the sync task
    let notify_clone = notify.clone();
    let sync_task = tokio::spawn(async move {
        sync_cache_to_redis(local_cache_clone, redis_be_cloned, notify_clone).await;
    });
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
    let redis_be_url = env::var("REDIS_STREAMS_URL").expect("REDIS_STREAMS_URL not set");

    // Create the Redis pool configuration
    let redis_cfg = RedisConfig {
        url: Some(redis_be_url.to_string()), // Update with your Redis URL
        pool: Some(PoolConfig {
            max_size: n_shards,
            ..Default::default()
        }),
        connection: None,
    };

    // Build the Redis pool
    let redis_be_pool = redis_cfg.create_pool(Some(Runtime::Tokio1)).unwrap();

    println!("Connecting to BE");
    let mut con_be_poller = redis_be.get_connection().unwrap_or_else(|err| {
        eprintln!("Failed to establish Redis BE connection: {}", err);
        std::process::exit(1); // Exit the program with an error code
    });

    let con_fe = redis_fe
        .get_multiplexed_async_connection()
        .await
        .expect("Failed to connect to Redis FE");
    // let mut con_be = redis_be
    //     .get_multiplexed_async_connection()
    //     // .get_connection()
    //     .await
    //     .unwrap();
    let mut con_be = redis_be.get_connection().unwrap_or_else(|err| {
        eprintln!("Failed to establish Redis FE connection: {}", err);
        std::process::exit(1); // Exit the program with an error code
    });

    let redis_fe_con = Arc::new(Mutex::new(con_fe));
    let redis_publisher = RedisPublisher::new(redis_fe_con, redis_fe, n_shards, shard);

    let mut last_id = "0".to_string();

    println!("Reading from Stream {}", &stream_key);

    let n_msg = 100;
    loop {
        match con_be_poller.xread_options(
            &[stream_key],
            &[last_id.clone()],
            &redis::streams::StreamReadOptions::default()
                .count(n_msg)
                .block(500), //.group(group_name, consumer_name),
        ) as Result<StreamReadReply, redis::RedisError>
        {
            Ok(result) => {
                let mut tasks = FuturesUnordered::new();
                for stream in result.keys {
                    let sc = stream.clone();
                    let s_ids: Vec<&String> = sc.ids.iter().map(|msg| &msg.id).collect();
                    let redis_pool = redis_be_pool.clone();
                    for message in stream.ids {
                        // *last_id = message.id.clone();
                        if let Some(redis::Value::Data(data)) = message.map.get("data") {
                            if let Ok(json_str) = std::str::from_utf8(&data) {
                                if let Ok(market_change) =
                                    serde_json::from_str::<MarketChange>(json_str)
                                {
                                    let local_cache = local_cache.clone();
                                    let redis_publisher = redis_publisher.clone();
                                    match redis_pool.get().await {
                                        Ok(mut conn) => {
                                            tasks.push(tokio::spawn(async move {
                                                process_mc(
                                                    market_change,
                                                    &mut conn,
                                                    local_cache,
                                                    redis_publisher,
                                                    n_shards,
                                                )
                                                .await;
                                            }));
                                        }
                                        Err(_) => todo!(),
                                    }
                                }
                            }
                        }
                        // Err(_) => todo!(),
                    }
                    // // Batch delete after processing all messages
                    if !s_ids.is_empty() {
                        let _ = con_be.xdel::<&str, &std::string::String, i64>(stream_key, &s_ids);
                    }
                }

                // Wait for all tasks to complete
                while let Some(result) = tasks.next().await {
                    if let Err(err) = result {
                        eprintln!("Message processing task failed: {:?}", err);
                    }
                }
            }

            // let msgs = handle_stream_result(
            //     result,
            //     &mut last_id,
            //     &mut con_be,
            //     local_cache.clone(),
            //     &stream_key,
            //     // &group_name, or
            //     redis_publisher.clone(), // &consumer_name,
            //     n_shards,
            // )
            // .await;
            // }
            Err(err) => {
                // log::error!("Redis Error reading from stream: {:?}", err);
                println!("Redis Error reading from stream: {:?}", err);
                std::process::exit(1);
            }
        }
    }
}

// async fn handle_stream_result(
//     result: StreamReadReply,
//     last_id: &mut String,
//     con_be: &mut PoolRedisConnection,
//     local_cache: Arc<Mutex<LocalCache>>,
//     stream_key: &str,
//     // group_name: &str,
//     redis_publisher: RedisPublisher,
//     n_shards: usize,
//     // consumer_name: &str,
// ) -> usize {
//     let mut n_msg = 0;
//     // Concurrent task pool
//     // let mut tasks: FuturesUnordered<JoinHandle<()>> = FuturesUnordered::new();

//     for stream in result.keys {
//         n_msg = stream.ids.len();
//         println!("{} {}", stream.key, n_msg);
//         let s_ids = stream.ids.clone();

//         for message in stream.ids {
//             *last_id = message.id.clone();
//             if let Some(redis::Value::Data(data)) = message.map.get("data") {
//                 if let Ok(json_str) = std::str::from_utf8(data) {
//                     if let Ok(market_change) = serde_json::from_str::<MarketChange>(json_str) {
//                         // if let Ok(msg) = serde_json::from_str::<JsonValue>(json_str) {
//                         //     if msg.get("op").and_then(JsonValue::as_str).unwrap_or("") == "mcm" {
//                         process_mc(
//                             market_change,
//                             con_be,
//                             local_cache.clone(),
//                             redis_publisher.clone(),
//                             n_shards,
//                         )
//                         .await;
//                     }
//                     //     }
//                     // }
//                 }
//             }

//             let id_strs: Vec<&String> = s_ids.iter().map(|StreamId { id, map: _ }| id).collect();
//             // let _ = con_be
//             //     .xack::<&str, &str, &std::string::String, String>(stream_key, group_name, &id_strs);
//             // .await;
//             // let _ = con_be.xdel::<&str, &std::string::String, String>(stream_key, &id_strs);
//             // .await;
//         }
//     }
//     return n_msg;
// }

async fn process_mc(
    market_change: MarketChange,
    con_be: &mut PoolRedisConnection,
    local_cache: Arc<Mutex<LocalCache>>,
    redis_publisher: RedisPublisher,
    n_shards: usize,
) {
    let mut cache = local_cache.lock().await;
    let ref_id = format!("bf_{}", market_change.market_id);
    // println!("market_id {}{:?}", ref_id, market_change.img);
    if market_change.img.is_none() == false && market_change.img.unwrap() == true {
        // Full snapshot
        //cache.delete(&ref_id.clone()); // Remove from local cache
        // cache.insert(ref_id.clone(), market_change.clone());
        // Store it in Redis
        let redis_hash_key = get_shard_hash(&ref_id, n_shards);
        let serialized = format!("{}", market_change);
        // let _: redis::RedisResult<()> = con_be.hset(redis_hash_key, &ref_id, serialized);
        let _ = con_be
            .hset::<std::string::String, &std::string::String, std::string::String, String>(redis_hash_key, &ref_id, serialized)
            .await
            // .map_err(|err| {
            //     eprintln!("Error setting hash in Redis: {:?}", err);
            //     err
            // }
            ;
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
        external_cached_obj = match retrieve_market_change_pooled(con_be, &ref_id, n_shards).await {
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
    if merge_market_change(&mut mc, &market_change) {
        let mc_clone = mc.clone();
        //cache.insert(ref_id.clone(), mc); 
        let redis_hash_key = get_shard_hash(&ref_id, n_shards);
        let serialized = format!("{}", mc_clone);
        let output = transform_market_change(&mc_clone);
        // let _ = con_be
        //     .hset::<std::string::String, &std::string::String, std::string::String, String>(redis_hash_key, &ref_id, serialized)
        //     .await;
        redis_publisher.publish(ref_id.clone(), output).await;

        // let serialized = format!("{}", mc);
        // let mut redis_con_clone = con_be.clone();
        // let result: redis::RedisResult<()> =
        // con_be
        //     .hset::<std::string::String, &std::string::String, std::string::String, String>(redis_hash_key, &ref_id, serialized)
        //     .await;
        // // con_be.hset(redis_hash_key, &ref_id, serialized).await;
        // if !result.is_ok() {
        //     //     log::info!("Successfully synced key {} to Redis", key);
        //     // } else {
        //     println!("Failed to sync key {} to Redis", ref_id);
        // }
        let result: deadpool_redis::redis::RedisResult<()> = con_be
            .hset::<String, &String, String, String>(redis_hash_key, &ref_id, serialized)
            .await
            .map(|_| ()); // Convert `Result<String, RedisError>` to `Result<(), RedisError>`

        if result.is_err() {
            println!("Failed to sync key {} to Redis", ref_id);
        }
    }
}

async fn subscribe_to_redis_topics(
    redis_client: RedisClient,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        match redis_client.get_async_connection().await {
            Ok(con) => {
                let mut pubsub = con.into_pubsub();

                // List of topics to subscribe
                let topics = ["RESTARTING"];

                // Subscribe to initial topics
                for &topic in &topics {
                    pubsub.subscribe(topic).await?;
                    println!("Subscribed to {}", topic);
                }

                // Reset attempt counter on successful connection
                attempt = 0;

                // Continuously listen for messages
                while let Some(msg) = pubsub.on_message().next().await {
                    if let Err(e) = handle_message(msg).await {
                        eprintln!("Error handling message: {}", e);
                    }
                }
            }
            Err(e) => {
                eprintln!(
                    "Failed to connect to Redis: {}. Retrying... (Attempt {})",
                    e, attempt
                );

                // Implement exponential backoff with a maximum delay
                let delay = (attempt as u64).min(1); // Cap at 64 seconds
                sleep(TokioDuration::from_secs(
                    2u64.pow(delay.try_into().unwrap()),
                ))
                .await;
            }
        }
    }
}

async fn handle_message(msg: redis::Msg) -> Result<(), String> {
    let payload: String = msg
        .get_payload()
        .map_err(|e| format!("Failed to get payload: {}", e))?;
    let channel = msg.get_channel_name();

    if channel == "RESTARTING" {
        eprintln!("RESTARTING {} {}", channel, payload);
        panic!("Exiting...due to RESTARTING");
        // exit(1);
    }
    Ok(())
}
