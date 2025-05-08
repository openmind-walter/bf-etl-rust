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

                let _result = Retry::spawn(retry_strategy, || {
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

                // match result {
                //     Ok(_) => log::info!("Message published to Redis topic: {}", market_id),
                //     Err(err) => log::error!(
                //         "Failed to publish message to Redis topic after retries: {}{:?}",
                //         market_id,
                //         err
                //     ),
                // }
            }
        });
    }

    fn start_subscription_task(&self, subscribed_market_ids: Arc<Mutex<HashSet<String>>>) {
        let redis_fe = self.redis_fe.clone();
        let n_shards = self.n_shards;
        let shard = self.shard;
        tokio::spawn(async move {
            let con = match redis_fe.get_async_connection().await {
                Ok(con) => con,
                Err(e) => {
                    panic!("Failed to get Redis connection: {}", e);
                }
            };

            let mut pubsub_con = con.into_pubsub();
            pubsub_con.subscribe("SUBSCRIBED").await.unwrap();
            pubsub_con.subscribe("UNSUBSCRIBED").await.unwrap();

            let mut stream = pubsub_con.on_message();
            while let Some(msg) = stream.next().await {
                let topic = msg.get_channel_name();
                let market_ids: String = msg.get_payload().unwrap();
                let mut subscribed_market_ids = subscribed_market_ids.lock().await;

                match topic {
                    "SUBSCRIBED" => {
                        for market_id in market_ids.split(',') {
                            // for market_id in market_ids.split(',').map(|s| s.to_string()) {
                            if shard == get_shard_key_with_num(market_id, n_shards) {
                                subscribed_market_ids.insert(market_id.to_string());
                            }
                        }
                        println!(
                            "#Subscribed Active Topics {:?}",
                            subscribed_market_ids.len()
                        );
                    }
                    "UNSUBSCRIBED" => {
                        for market_id in market_ids.split(',') {
                            subscribed_market_ids.remove(market_id);
                        }
                        println!(
                            "#UnSubscribed Active Topics {:?}",
                            subscribed_market_ids.len()
                        );
                    }
                    _ => {}
                }
            }
        });
    }

    pub async fn publish(&self, market_id: String, message: String) {
        let is_subscribed = {
            let subscribed_market_ids = self.subscribed_market_ids.lock().await;
            subscribed_market_ids.contains(&market_id)
        };

        if is_subscribed {
            if let Err(err) = self.sender.send((market_id, message)).await {
                println!("Failed to queue message for Redis publishing: {:?}", err);
            }
        }
    }

    // pub async fn publish(&self, market_id: String, message: String) {
    //     let is_subscribed = {
    //         let subscribed_market_ids = self.subscribed_market_ids.lock().await;
    //         subscribed_market_ids.contains(&market_id)
    //     };

    //     if is_subscribed {
    //         if let Err(err) = self.sender.send((market_id, message)).await {
    //             log::error!("Failed to queue message for Redis publishing: {:?}", err);
    //         }
    //     } else {
    //         log::warn!(
    //             "Market ID {} is not subscribed. Message not queued.",
    //             market_id
    //         );
    //     }
    // }

    // fn start_subscription_task(&self, subscribed_market_ids: Arc<Mutex<HashSet<String>>>) {
    //     let redis_client = self.redis_fe.clone();
    //     let n_shards = self.n_shards;
    //     let shard = self.shard;

    //     tokio::spawn(async move {
    //         // Get a connection from the client for pub/sub
    //         let mut pubsub_con = match redis_client.get_async_connection().await {
    //             Ok(con) => con.into_pubsub(),
    //             Err(e) => {
    //                 eprintln!("Failed to get Redis connection: {}", e);
    //                 return;
    //             }
    //         };

    //         // if let Err(e) = pubsub_con.subscribe("TOPICS_CHANGED").await {
    //         //     eprintln!("Failed to subscribe to TOPICS_CHANGED: {}", e);
    //         //     return;
    //         // }

    //         // // Create an interval for calling get_market_ids every 30 seconds
    //         // let mut interval = time::interval(Duration::from_secs(30));

    //         // Stream messages and handle them
    //         let mut on_message = pubsub_con.on_message();
    //         loop {
    //             tokio::select! {
    //                 Some(msg) = on_message.next() => {
    //                     let topic = msg.get_channel_name();
    //                     println!("Received message on topic: {}", topic);

    //                     if topic == "SUBSCRIBED_TOPICS" {
    //                       let market_ids: String = match msg.get_payload() {
    //                         Ok(payload) => payload,
    //                         Err(e) => {
    //                             eprintln!("Failed to get payload from message: {:?}", e);
    //                             continue;
    //                         }
    //                     };
    //                       let mut subscribed_market_ids = subscribed_market_ids.lock().await;
    //                       for market_id in market_ids.split(',') {
    //                           // for market_id in market_ids.split(',').map(|s| s.to_string()) {
    //                           if shard == get_shard_key_with_num(market_id, n_shards) {
    //                               subscribed_market_ids.insert(market_id.to_string());
    //                           }
    //                       }
    //                       println!("#Active Topics {:?}", subscribed_market_ids.len());

    //                     }
    //                         // // Get a new connection from the client for commands
    //                         // let mut con_fe = match redis_client.get_async_connection().await {
    //                         //     Ok(con) => con,
    //                         //     Err(e) => {
    //                         //         eprintln!("Failed to get Redis connection: {}", e);
    //                         //         continue;
    //                         //     }
    //                         // };

    //                         // let mut market_ids = subscribed_market_ids.lock().await;
    //                         // if let Err(e) = get_market_ids(
    //                         //     &mut con_fe,
    //                         //     "FEED_TOPICS_*",
    //                         //     &mut market_ids,
    //                         //     n_shards,
    //                         //     shard,
    //                         // )
    //                         // .await
    //                         // {
    //                         //     eprintln!("Failed to update market IDs: {}", e);
    //                         // }
    //                     // }
    //                 }
    //                 // _ = {}
    //                 // interval.tick() => {
    //                 //     // Periodically call get_market_ids
    //                 //     println!("Fetching all topics from Redis");
    //                 //     let mut con_fe = match redis_client.get_async_connection().await {
    //                 //         Ok(con) => con,
    //                 //         Err(e) => {
    //                 //             eprintln!("Failed to get Redis connection: {}", e);
    //                 //             continue;
    //                 //         }
    //                 //     };

    //                 //     let mut market_ids = subscribed_market_ids.lock().await;
    //                 //     if let Err(e) = Self::get_market_ids(
    //                 //         &mut con_fe,
    //                 //         "FEED_TOPICS_*",
    //                 //         &mut market_ids,
    //                 //         n_shards,
    //                 //         shard,
    //                 //     )
    //                 //     .await
    //                 //     {
    //                 //         eprintln!("Failed to update market IDs: {}", e);
    //                 //     }
    //                 //     drop(con_fe);
    //                 // }
    //             }
    //         }
    //     });
    // }

    // fn start_subscription_task(&self, subscribed_market_ids: Arc<Mutex<HashSet<String>>>) {
    //     let redis_client = self.redis_fe.clone();
    //     let n_shards = self.n_shards;
    //     let shard = self.shard;
    //     tokio::spawn(async move {
    //         // Get a connection from the client for pub/sub
    //         let mut pubsub_con = match redis_client.get_async_connection().await {
    //             Ok(con) => con.into_pubsub(),
    //             Err(e) => {
    //                 eprintln!("Failed to get Redis connection: {}", e);
    //                 return;
    //             }
    //         };

    //         if let Err(e) = pubsub_con.subscribe("TOPICS_CHANGED").await {
    //             eprintln!("Failed to subscribe to TOPICS_CHANGED: {}", e);
    //             return;
    //         }

    //         // Stream messages and handle them
    //         let mut on_message = pubsub_con.on_message();
    //         while let Some(msg) = on_message.next().await {
    //             let topic = msg.get_channel_name();
    //             println!("Received message on topic: {}", topic);

    //             let _market_ids_payload: String = match msg.get_payload() {
    //                 Ok(payload) => payload,
    //                 Err(e) => {
    //                     eprintln!("Failed to get payload from message: {:?}", e);
    //                     continue;
    //                 }
    //             };

    //             if topic == "TOPICS_CHANGED" {
    //                 // Get a new connection from the client for commands
    //                 let mut con_fe = match redis_client.get_async_connection().await {
    //                     Ok(con) => con,
    //                     Err(e) => {
    //                         eprintln!("Failed to get Redis connection: {}", e);
    //                         continue;
    //                     }
    //                 };

    //                 let mut market_ids = subscribed_market_ids.lock().await;
    //                 if let Err(e) = Self::get_market_ids(
    //                     &mut con_fe,
    //                     "FEED_TOPICS_*",
    //                     &mut market_ids,
    //                     n_shards,
    //                     shard,
    //                 )
    //                 .await
    //                 {
    //                     eprintln!("Failed to update market IDs: {}", e);
    //                 }
    //             }
    //         }
    //     });
    // }

    // async fn get_market_ids(
    //     conn: &mut redis::aio::Connection,
    //     pattern: &str,
    //     subscribed_topics: &mut HashSet<String>,
    //     n_shards: usize,
    //     shard: usize,
    // ) -> RedisResult<HashSet<String>> {
    //     let mut market_ids = HashSet::new();

    //     // Collect all keys
    //     let mut keys = Vec::new();
    //     {
    //         let mut async_iter: AsyncIter<String> = conn.scan_match(pattern).await?;
    //         while let Some(key) = async_iter.next_item().await {
    //             keys.push(key);
    //         }
    //     } // End the mutable borrow of `conn` here

    //     // Retrieve values for collected keys
    //     for key in keys {
    //         let serialized: Option<String> = conn.get(&key).await?;
    //         if let Some(serialized) = serialized {
    //             for market_id in serialized.split(',') {
    //                 if shard == get_shard_key_with_num(market_id, n_shards) {
    //                     market_ids.insert(market_id.to_string());
    //                 }
    //             }
    //         }
    //     }

    //     // Update the subscribed_topics
    //     subscribed_topics.clear(); // Clear existing entries
    //     subscribed_topics.extend(market_ids.clone()); // Add new entries

    //     println!("#Topics {}", subscribed_topics.len());
    //     Ok(market_ids)
    // }

    // fn get_shard_key_with_num(market_id: &str, n_shards: usize) -> usize {
    //     // Placeholder function to determine shard key
    //     // Replace with actual implementation
    //     market_id.len() % n_shards
    // }
}
