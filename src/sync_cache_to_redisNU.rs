use crate::local_cache::LocalCache;
use bf_model::full_update::MarketCache;
use redis::aio::MultiplexedConnection;
use redis::AsyncCommands;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};
use tokio::time::{interval, Duration};

pub async fn sync_cache_to_redis(
    local_cache: Arc<Mutex<LocalCache>>,
    redis_client: redis::Client,
    // running: Arc<AtomicBool>,
) {
    let mut interval = interval(Duration::from_secs(5));
    let redis_con = redis_client
        .get_multiplexed_async_connection()
        .await
        .expect("Failed to connect to Redis");

    let redis_con = Arc::new(Mutex::new(redis_con));
    let (tx, mut rx) = mpsc::channel::<(Vec<String>, Arc<Mutex<MultiplexedConnection>>)>(100);

    let local_cache_clone = local_cache.clone();
    tokio::spawn(async move {
        while let Some((keys_to_sync, redis_con)) = rx.recv().await {
            let mut redis_con_lock = redis_con.lock().await;
            sync_cache(&local_cache_clone, keys_to_sync, &mut redis_con_lock).await;
        }
    });

    loop {
        interval.tick().await;
        // if !running.load(Ordering::SeqCst) {
        //     // Perform final sync before exit
        //     println!("Performing Final sync...");
        //     {
        //         let mut cache = local_cache.lock().await;
        //         cache.cleanup();
        //     }
        //     sync_cache(local_cache.clone(), &mut redis_con).await;
        //     break;
        // }

        let mut cache = local_cache.lock().await;
        let keys_to_sync: Vec<String> = cache.modified_keys.drain().collect();
        drop(cache); // Release the lock before sending keys

        if !keys_to_sync.is_empty() {
            let redis_con_clone = redis_con.clone();
            tx.send((keys_to_sync, redis_con_clone))
                .await
                .expect("Failed to send sync task");
        }
    }
}

pub async fn sync_cache(
    local_cache: &Arc<Mutex<LocalCache>>,
    keys_to_sync: Vec<String>,
    redis_con: &mut MultiplexedConnection,
) {
    let mut tasks = Vec::new();

    for key in keys_to_sync {
        let cache = local_cache.lock().await;
        let value = cache.get(&key).cloned();
        drop(cache); // Release the lock before processing the Redis operation

        if let Some(mc) = value {
            let serialized = format!("{}", mc);
            let mut redis_con_clone = redis_con.clone();
            tasks.push(tokio::spawn(async move {
                let result: redis::RedisResult<()> =
                    redis_con_clone.hset("market_cache", &key, serialized).await;
                if result.is_ok() {
                    log::info!("Successfully synced key {} to Redis", key);
                } else {
                    log::error!("Failed to sync key {} to Redis", key);
                }
            }));
        }
    }

    // Wait for all tasks to complete
    for task in tasks {
        if let Err(err) = task.await {
            log::error!("Task failed: {:?}", err);
        }
    }
}
