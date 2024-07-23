use dotenv::dotenv;
use memcache::Client;
use redis::aio::MultiplexedConnection;
use redis::streams::StreamReadReply;
use redis::Commands;
use redis::{AsyncCommands, Client as RedisClient};
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::env;

#[tokio::main]
async fn main() {
    dotenv().ok();
    env_logger::init();

    let redis_be_url = env::var("REDIS_BE_URL").expect("REDIS_BE_URL not set");
    let redis_fe_url = env::var("REDIS_FE_URL").expect("REDIS_FE_URL not set");
    let memcached_server = env::var("MEMCACHED_SERVER").expect("MEMCACHED_SERVER not set");

    let redis_be = RedisClient::open(redis_be_url.clone()).expect("Invalid Redis BE URL");
    let redis_fe = RedisClient::open(redis_fe_url.clone()).expect("Invalid Redis FE URL");
    let memcached = Client::connect(&*memcached_server).expect("Failed to connect to Memcached");
    read_from_stream(redis_be, redis_fe, memcached).await;
}

async fn read_from_stream(redis_be: RedisClient, redis_fe: RedisClient, memcached: Client) {
    let mut con_be = redis_be
        .get_connection()
        .expect("Failed to connect to Redis BE");
    let mut con_fe = redis_fe
        .get_multiplexed_async_std_connection()
        .await
        .expect("Failed to connect to Redis FE");
    let stream_key = "bf_test";
    let mut last_id = "0".to_string();

    loop {
        let _ = match con_be.xread_options(
            &[stream_key],
            &[last_id.clone()],
            &redis::streams::StreamReadOptions::default()
                .count(1000)
                .block(0),
        ) {
            Ok(result) => {
                handle_stream_result(result, &mut last_id, &mut con_fe, memcached.clone()).await;
            }
            Err(err) => log::error!("Error reading from stream: {:?}", err),
        };
    }
}

async fn publish_to_redis(
    redis: &mut redis::aio::MultiplexedConnection,
    market_id: &str,
    message: &str,
) {
    let result: redis::RedisResult<()> = redis.publish(market_id, message).await;

    match result {
        Ok(_) => {
            log::info!("Message published to Redis topic: {}", market_id);
        }
        Err(err) => {
            log::error!("Failed to publish message to Redis topic: {:?}", err);
        }
    }
}

async fn handle_stream_result(
    result: StreamReadReply,
    last_id: &mut String,
    con_fe: &mut redis::aio::MultiplexedConnection,
    memcached: Client,
) {
    for stream in result.keys {
        println!("# of messages {}", stream.ids.len());
        for message in stream.ids {
            *last_id = message.id.clone();

            let map: HashMap<String, redis::Value> = message.map;
            if let Some(value) = map.get("data") {
                if let redis::Value::Data(data) = value {
                    // Parse the JSON string
                    let json_str = std::str::from_utf8(data).unwrap();
                    let msg: JsonValue = serde_json::from_str(json_str).unwrap_or_default();

                    // Handle the parsed JSON
                    if let Some(op_value) = msg.get("op") {
                        if op_value.as_str().unwrap_or("") != "mcm" {
                            continue;
                        }
                        //                        println!("Processing message: {:?}", obj);
                        process_mc(msg.clone(), con_fe, memcached.clone()).await;
                        continue;
                    } else {
                        println!("Missing 'op' field in message: {:?}", msg);
                        continue;
                    }
                } else {
                    println!("Expected Value::Data but got {:?}", value);
                }
            } else {
                // println!("Missing 'data' field in message: {:?}", &message);
            }
        }
    }
}

async fn process_mc(msg: JsonValue, con_fe: &mut MultiplexedConnection, memcached: Client) {
    if let Some(mc) = msg.get("mc").unwrap().as_array() {
        for mc_item in mc {
            if let Some(id) = mc_item.get("id") {
                let ref_id = format!("bf_{}", id.as_str().unwrap());
                let obj = serde_json::to_string(&mc_item).unwrap();
                if mc_item.get("img").is_none() {
                    println!("> {}", ref_id);
                    // let memcached_clone = memcached.clone();
                    let ref_id_clone = ref_id.clone();
                    let res = { memcached.get(&ref_id_clone) };
                    if let Ok(Some(value)) = res {
                        let s = String::from_utf8(value).unwrap();
                        // TODO: Update Logic
                    } else {
                        println!("ERROR Not in MemCache {}", ref_id);
                        // log::error!("Not in Memcache {}", ref_id_clone);
                    }
                } else {
                    println!(">>>> {}", ref_id);
                    // println!("Full Image {}", mc_item);
                }
                let _ = memcached.set(&ref_id, obj.as_bytes(), 0);
                println!("== {}", ref_id);
                // log::info!("Message stored in Memcached with key: {}", ref_id);
                publish_to_redis(con_fe, &ref_id, &obj).await;
            }
        }
    }
}
