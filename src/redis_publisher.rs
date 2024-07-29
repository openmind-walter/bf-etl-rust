use bf_common_utils::shard_key::get_shard_key_with_num;
use redis::aio::MultiplexedConnection;
use redis::{AsyncCommands, Client};
use std::collections::HashSet;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};
use tokio_retry::strategy::{jitter, ExponentialBackoff};
use tokio_retry::Retry;
use tokio_stream::StreamExt;
#[derive(Clone)]
pub struct RedisPublisher {
    con_fe: Arc<Mutex<MultiplexedConnection>>,
    sender: mpsc::Sender<(String, String)>,
    subscribed_market_ids: Arc<Mutex<HashSet<String>>>,
    redis_fe: Client,
    n_shards: usize,
    shard: usize,
}

impl RedisPublisher {
    pub fn new(
        con_fe: Arc<Mutex<MultiplexedConnection>>,
        redis_fe: Client,
        n_shards: usize,
        shard: usize,
    ) -> Self {
        let (sender, receiver) = mpsc::channel(100);
        let subscribed_market_ids = Arc::new(Mutex::new(HashSet::new()));
        let publisher = RedisPublisher {
            con_fe,
            sender,
            subscribed_market_ids: subscribed_market_ids.clone(),
            redis_fe,
            n_shards,
            shard,
        };
        publisher.start_publisher_task(receiver);
        publisher.start_subscription_task(subscribed_market_ids);
        publisher
    }

    fn start_publisher_task(&self, mut receiver: mpsc::Receiver<(String, String)>) {
        let con_fe = self.con_fe.clone();
        tokio::spawn(async move {
            while let Some((market_id, message)) = receiver.recv().await {
                let con_fe = con_fe.clone();

                let retry_strategy = ExponentialBackoff::from_millis(1000)
                    .map(jitter) // Add jitter to delays
                    .take(5); // Number of retries

                let result = Retry::spawn(retry_strategy, || {
                    let con_fe = con_fe.clone();
                    let market_id = market_id.clone();
                    let message = message.clone();
                    async move {
                        let mut con_fe_lock = con_fe.lock().await;
                        con_fe_lock
                            .publish::<&str, String, u32>(&market_id, message.clone())
                            .await
                    }
                })
                .await;

                match result {
                    Ok(_) => log::info!("Message published to Redis topic: {}", market_id),
                    Err(err) => log::error!(
                        "Failed to publish message to Redis topic after retries: {}{:?}",
                        market_id,
                        err
                    ),
                }
            }
        });
    }

    fn start_subscription_task(&self, subscribed_market_ids: Arc<Mutex<HashSet<String>>>) {
        let redis_fe = self.redis_fe.clone();
        let n_shards = self.n_shards;
        let shard = self.shard;
        tokio::spawn(async move {
            // Get a multiplexed connection
            let mut conn = match redis_fe.get_multiplexed_async_connection().await {
                Ok(con) => con,
                Err(e) => {
                    eprintln!("Failed to get Redis connection: {}", e);
                    return;
                }
            };

            let mut subscribed_market_ids = subscribed_market_ids.lock().await;
            get_current_subscribed_topics(&mut conn, n_shards, shard, &mut subscribed_market_ids)
                .await;

            // Retrieve a value from Redis of current subscribed
            // if let Ok(Some(market_ids)) = con_fe.get::<_, Option<String>>("SUBSCRIBED_TOPICS").await
            // {
            //     let mut subscribed_market_ids = subscribed_market_ids.lock().await;
            //     for market_id in market_ids.split(',') {
            //         if shard == get_shard_key_with_num(market_id, n_shards) {
            //             subscribed_market_ids.insert(market_id.to_string());
            //         }
            //     }
            //     println!("#Active Topics {:?}", subscribed_market_ids.len());
            // }

            // drop(con_fe); // Release the multiplexed connection

            // let con = match redis_fe.get_async_connection().await {
            //     Ok(con) => con,
            //     Err(e) => {
            //         eprintln!("Failed to get Redis connection: {}", e);
            //         return;
            //     }
            // };

            let con_fe = match redis_fe.get_async_connection().await {
                Ok(con) => con,
                Err(e) => {
                    eprintln!("Failed to get Redis connection: {}", e);
                    return;
                }
            };
            let mut pubsub_con = con_fe.into_pubsub();
            if let Err(e) = pubsub_con.subscribe("SUBSCRIBED_TOPICS").await {
                eprintln!("Failed to subscribe to SUBSCRIBED_TOPICS: {}", e);
                return;
            }
            if let Err(e) = pubsub_con.subscribe("UNSUBSCRIBED_TOPICS").await {
                eprintln!("Failed to subscribe to UNSUBSCRIBED_TOPICS: {}", e);
                return;
            }

            let mut on_message = pubsub_con.on_message();
            while let Some(msg) = on_message.next().await {
                let topic = msg.get_channel_name();
                println!("Received message on topic: {}", topic);
                let market_ids: String = match msg.get_payload() {
                    Ok(payload) => payload,
                    Err(e) => {
                        eprintln!("Failed to get payload from message: {:?}{}", msg, e);
                        continue;
                    }
                };

                match topic {
                    "SUBSCRIBED_TOPICS" => {
                        get_current_subscribed_topics(
                            &mut conn,
                            n_shards,
                            shard,
                            &mut subscribed_market_ids,
                        )
                        .await;
                        // let mut subscribed_market_ids = subscribed_market_ids.lock().await;
                        // for market_id in market_ids.split(',') {
                        //     // for market_id in market_ids.split(',').map(|s| s.to_string()) {
                        //     if shard == get_shard_key_with_num(market_id, n_shards) {
                        //         subscribed_market_ids.insert(market_id.to_string());
                        //     }
                        // }
                        println!("#Active Topics {:?}", subscribed_market_ids.len());
                    }
                    "UNSUBSCRIBED_TOPICS" => {
                        get_current_subscribed_topics(
                            &mut conn,
                            n_shards,
                            shard,
                            &mut subscribed_market_ids,
                        )
                        .await;
                        // let mut subscribed_market_ids = subscribed_market_ids.lock().await;
                        // for market_id in market_ids.split(',') {
                        //     // for market_id in market_ids.split(',').map(|s| s.to_string()) {
                        //     subscribed_market_ids.remove(market_id);
                        // }
                        println!("#Active Topics {:?}", subscribed_market_ids.len());
                    }
                    _ => {}
                }
            }
        });
    }

    // fn start_subscription_task(&self, subscribed_market_ids: Arc<Mutex<HashSet<String>>>) {
    //     let redis_fe = self.redis_fe.clone();
    //     tokio::spawn(async move {
    //         // Get a multiplexed connection
    //         let con_fe = match redis_fe.get_multiplexed_async_connection().await {
    //             Ok(con) => con, //Arc::new(Mutex::new(con)), // Use Arc and Mutex for shared access
    //             Err(e) => {
    //                 panic!("Failed to get Redis connection: {}", e);
    //             }
    //         };

    //         // Clone the connection for further use
    //         // let con_fe_clone = con_fe.clone();

    //         // Retrieve a value from Redis of current subscribed
    //         let market_ids: Option<String> = {
    //             // let mut con_fe = con_fe_clone.lock().await;
    //             let result: redis::RedisResult<Option<String>> =
    //                 con_fe_lock.get("SUBSCRIBED_TOPICS").await;
    //             match result {
    //                 Ok(value) => value, // This will be Some(String) if found, None otherwise
    //                 Err(e) => {
    //                     eprintln!("Failed to get value from Redis: {}", e);
    //                     None // Return None if there was an error
    //                 }
    //             }
    //         };
    //         if !market_ids.is_none() {
    //             let mut subscribed_market_ids = subscribed_market_ids.lock().await;
    //             for market_id in market_ids.unwrap().split(',') {
    //                 subscribed_market_ids.insert(market_id.to_string());
    //             }
    //             // println!("Current Topics {:?}", &subscribed_market_ids);
    //             println!("#Active Topics {:?}", &subscribed_market_ids.len());
    //         }
    //         drop(con_fe);
    //         // match redis_fe.get_async_connection().await {
    //         //     Ok(mut con_fe) => {
    //         //         let comma_separated_keys = con_fe.get::<String>("SUBSCRIBED_TOPICS");
    //         //     }
    //         //     Err(e) => {
    //         //         panic!("[Failed] Redis Store SUBSCRIBED_TOPICS {}", e);
    //         //     }
    //         // }
    //         let con = match redis_fe.get_async_connection().await {
    //             Ok(con) => con,
    //             Err(e) => {
    //                 panic!("Failed to get Redis connection: {}", e);
    //             }
    //         };

    //         let mut pubsub_con = con.into_pubsub();
    //         if let Err(e) = pubsub_con.subscribe("SUBSCRIBED_TOPICS").await {
    //             panic!("Failed to subscribe to SUBSCRIBED_TOPICS: {}", e);
    //         }
    //         if let Err(e) = pubsub_con.subscribe("UNSUBSCRIBED_TOPICS").await {
    //             panic!("Failed to subscribe to UNSUBSCRIBED_TOPICS: {}", e);
    //         }

    //         // println!("Subscribed to topics");
    //         loop {
    //             let mut on_message = pubsub_con.on_message();
    //             while let Some(msg) = on_message.next().await {
    //                 let topic = msg.get_channel_name();
    //                 println!("Received message on topic: {}", topic);
    //                 let market_ids: String = match msg.get_payload() {
    //                     Ok(payload) => payload,
    //                     Err(e) => {
    //                         eprintln!("Failed to get payload from message: {:?}{}", msg, e);
    //                         continue; // Skip this iteration on error
    //                     }
    //                 };
    //                 // println!("{} {}", topic, market_ids);
    //                 let mut subscribed_market_ids = subscribed_market_ids.lock().await;
    //                 match topic {
    //                     "SUBSCRIBED_TOPICS" => {
    //                         let vec: Vec<String> =
    //                             market_ids.split(',').map(|s| s.to_string()).collect();
    //                         for market_id in vec {
    //                             subscribed_market_ids.insert(market_id);
    //                         }
    //                         println!("#Active Topics {:?}", &subscribed_market_ids.len());
    //                         println!("Subscribed {:?}", subscribed_market_ids);
    //                     }
    //                     "UNSUBSCRIBED_TOPICS" => {
    //                         let vec: Vec<String> =
    //                             market_ids.split(',').map(|s| s.to_string()).collect();
    //                         for market_id in vec {
    //                             subscribed_market_ids.remove(&market_id);
    //                         }
    //                         println!("#Active Topics {:?}", &subscribed_market_ids.len());
    //                         // println!("Subscribed {:?}", subscribed_market_ids);
    //                     }
    //                     _ => {}
    //                 }
    //             }
    //         }
    //     });
    // }

    pub async fn publish(&self, market_id: String, message: String) {
        let is_subscribed = {
            let subscribed_market_ids = self.subscribed_market_ids.lock().await;
            subscribed_market_ids.contains(&market_id)
        };

        if is_subscribed {
            if let Err(err) = self.sender.send((market_id, message)).await {
                println!("Failed to queue message for Redis publishing: {:?}", err);
                // log::error!("Failed to queue message for Redis publishing: {:?}", err);
            }
            // } else {
            //     log::warn!(
            //         "Market ID {} is not subscribed. Message not queued.",
            //         market_id
            //     );
        }
    }
}

async fn get_current_subscribed_topics(
    conn: &mut MultiplexedConnection,
    n_shards: usize,
    shard: usize,
    subscribed_market_ids: &mut HashSet<String>,
) {
    match conn.hkeys::<_, Vec<String>>("FEED_TOPICS").await {
        Ok(feed_keys) => {
            for feed_key in feed_keys {
                match conn
                    .hget::<_, _, Option<String>>("FEED_TOPICS", &feed_key)
                    .await
                {
                    Ok(Some(serialized)) => {
                        for market_id in serialized.split(',') {
                            if shard == get_shard_key_with_num(market_id, n_shards) {
                                subscribed_market_ids.insert(market_id.to_string());
                            }
                        }
                    }
                    Ok(None) => {
                        println!("No value found for feed key: {}", feed_key);
                    }
                    Err(err) => {
                        println!("Error retrieving value for feed key {}: {}", feed_key, err);
                    }
                }
            }
        }
        Err(err) => {
            println!("Error retrieving feed keys: {}", err);
        }
    }
}
