mod local_cache;
pub mod sync_cache_to_memcached;

use dotenv::dotenv;
use memcache::Client as MemcachedClient;
use redis::aio::MultiplexedConnection;
use redis::streams::{StreamId, StreamKey, StreamReadReply};
use redis::{AsyncCommands, Client as RedisClient, RedisResult};
use serde_json::Value as JsonValue;
use std::env;
use std::sync::Arc;
use tokio::sync::Mutex;

use local_cache::LocalCache;
use sync_cache_to_memcached::sync_cache_to_memcached;
// mod local_cache::LocalCache;

#[tokio::main]
async fn main() {
    dotenv().ok();
    env_logger::init();

    let redis_be_url = env::var("REDIS_BE_URL").expect("REDIS_BE_URL not set");
    let redis_fe_url = env::var("REDIS_FE_URL").expect("REDIS_FE_URL not set");
    let memcached_server = env::var("MEMCACHED_SERVER").expect("MEMCACHED_SERVER not set");

    let redis_be = RedisClient::open(redis_be_url).expect("Invalid Redis BE URL");
    let redis_fe = RedisClient::open(redis_fe_url).expect("Invalid Redis FE URL");
    let memcached =
        MemcachedClient::connect(&*memcached_server).expect("Failed to connect to Memcached");
    let memcached_cloned = memcached.clone();

    let local_cache = Arc::new(Mutex::new(LocalCache::new(100)));
    let local_cache_clone = Arc::clone(&local_cache);

    // Start the background sync task
    tokio::spawn(async move {
        sync_cache_to_memcached(local_cache_clone, memcached_cloned).await;
    });

    read_from_stream(redis_be, redis_fe, memcached, local_cache).await;
}

async fn read_from_stream(
    redis_be: RedisClient,
    redis_fe: RedisClient,
    memcached: MemcachedClient,
    local_cache: Arc<Mutex<LocalCache>>,
) {
    let mut con_be = redis_be
        .get_multiplexed_async_connection()
        .await
        .expect("Failed to connect to Redis BE");
    let mut con_fe = redis_fe
        .get_multiplexed_async_connection()
        .await
        .expect("Failed to connect to Redis FE");

    // Stream details
    let stream_key = "bf_test";
    let group_name = "tmygroup";
    let consumer_name = "consumer10";

    // let created: Result<(), _> = con_be
    //     .xgroup_create_mkstream(stream_key, group_name, "0-0")
    //     .await;
    // if let Err(e) = created {
    //     println!("Group already exists: {e:?}")
    // }

    let mut last_id = "0".to_string();

    loop {
        match con_be
            .xread_options(
                &[stream_key],
                &[last_id.clone()],
                &redis::streams::StreamReadOptions::default()
                    .count(1000)
                    .block(100), // .group(group_name, consumer_name),
            )
            .await
        {
            Ok(result) => {
                handle_stream_result(
                    result,
                    &mut last_id,
                    &mut con_fe,
                    &mut con_be,
                    memcached.clone(),
                    local_cache.clone(),
                    &stream_key,
                    &group_name,
                    // &consumer_name,
                )
                .await;
            }
            Err(err) => {
                log::error!("Error reading from stream: {:?}", err);
                panic!("Redis Error")
            }
        }
        println!("looping...");
    }
}
async fn publish_to_redis(redis: &mut MultiplexedConnection, market_id: &str, message: &str) {
    match redis
        .publish::<&str, &str, String>(market_id, message)
        .await
    {
        Ok(_) => log::info!("Message published to Redis topic: {}", market_id),
        Err(err) => log::error!("Failed to publish message to Redis topic: {:?}", err),
    }
}
async fn handle_stream_result(
    result: StreamReadReply,
    last_id: &mut String,
    con_fe: &mut MultiplexedConnection,
    con_be: &mut MultiplexedConnection,
    memcached: MemcachedClient,
    local_cache: Arc<Mutex<LocalCache>>,
    stream_key: &str,
    group_name: &str,
    // consumer_name: &str,
) {
    for stream in result.keys {
        println!("# msg {} {}", stream.key, stream.ids.len());
        let s_ids = stream.ids.clone();
        let id_strs: Vec<&String> = s_ids.iter().map(|StreamId { id, map: _ }| id).collect();

        for message in stream.ids {
            *last_id = message.id.clone();
            if let Some(redis::Value::Data(data)) = message.map.get("data") {
                if let Ok(json_str) = std::str::from_utf8(data) {
                    if let Ok(msg) = serde_json::from_str::<JsonValue>(json_str) {
                        if msg.get("op").and_then(JsonValue::as_str).unwrap_or("") == "mcm" {
                            process_mc(msg, con_fe, memcached.clone(), local_cache.clone()).await;
                        }
                    }
                }
            }
        }
        let _ = con_be
            .xack::<&str, &str, &std::string::String, String>(stream_key, group_name, &id_strs)
            .await;
        let _ = con_be
            .xdel::<&str, &std::string::String, String>(stream_key, &id_strs)
            .await;
    }
}

async fn process_mc(
    msg: JsonValue,
    con_fe: &mut MultiplexedConnection,
    memcached: MemcachedClient,
    local_cache: Arc<Mutex<LocalCache>>,
) {
    let mut cache = local_cache.lock().await;
    if let Some(mc_array) = msg.get("mc").and_then(JsonValue::as_array) {
        for mc_item in mc_array {
            if let Some(id) = mc_item.get("id").and_then(JsonValue::as_str) {
                let ref_id = format!("bf_{}", id);
                let obj = serde_json::to_string(mc_item).unwrap();
                if mc_item.get("img").is_none() {
                    if cache.get(&ref_id).is_none() {
                        if let Ok(Some(value)) = memcached.get(&ref_id) {
                            let c_obj = String::from_utf8(value).unwrap();
                            cache.insert(ref_id.clone(), c_obj);
                            // TODO: Update Logic
                        } else {
                            log::error!("Not in Memcache {}", ref_id);
                            continue;
                        }
                    }
                    let c_obj = cache.get(&ref_id).unwrap();
                    println!(">> {}", ref_id);
                } else {
                    println!(">>>> {}", ref_id);
                }
                cache.insert(ref_id.clone(), obj.clone());

                // memcached.set(&ref_id, obj.as_bytes(), 0).unwrap();
                // publish_to_redis(con_fe, &ref_id, &obj).await;
            }
        }
    }
}
