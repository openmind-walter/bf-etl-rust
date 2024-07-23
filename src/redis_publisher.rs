use redis::aio::MultiplexedConnection;
use redis::AsyncCommands;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};
use tokio_retry::strategy::{jitter, ExponentialBackoff};
use tokio_retry::Retry;

#[derive(Clone)]
pub struct RedisPublisher {
    con_fe: Arc<Mutex<MultiplexedConnection>>,
    sender: mpsc::Sender<(String, String)>,
}

impl RedisPublisher {
    pub fn new(con_fe: Arc<Mutex<MultiplexedConnection>>) -> Self {
        let (sender, receiver) = mpsc::channel(100);
        let publisher = RedisPublisher { con_fe, sender };
        publisher.start_publisher_task(receiver);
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

    pub async fn publish(&self, market_id: String, message: String) {
        if let Err(err) = self.sender.send((market_id, message)).await {
            log::error!("Failed to queue message for Redis publishing: {:?}", err);
        }
    }
}
