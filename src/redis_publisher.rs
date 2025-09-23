use bf_common_utils::shard_key::get_shard_key_with_num;
use redis::aio::MultiplexedConnection;
use redis::{AsyncCommands, Client};
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};
use tokio_retry::strategy::{jitter, ExponentialBackoff};
use tokio_retry::Retry;
use tokio_stream::StreamExt;
use dashmap::DashSet;

#[derive(Clone)]
pub struct RedisPublisher {
    con_fe: Arc<Mutex<MultiplexedConnection>>,
    sender: mpsc::Sender<(String, String)>,
    subscribed_market_ids: Arc<DashSet<String>>,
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
        let (sender, receiver) = mpsc::unbounded_channel();
        let subscribed_market_ids = Arc::new(DashSet::new());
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

    fn start_subscription_task(&self, subscribed_market_ids: Arc<DashSet<String>>) {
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
                let mut subscribed_market_ids = subscribed_market_ids.clone();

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
            let subscribed_market_ids = self.subscribed_market_ids.clone();
            subscribed_market_ids.contains(&market_id)
        };

        if is_subscribed {
            if let Err(err) = self.sender.send((market_id, message)).await {
                println!("Failed to queue message for Redis publishing: {:?}", err);
            }
        }
    }
}
