use std::sync::Arc;

use tokio::time::Duration;

use tokio::{sync::Mutex, time::interval};

use crate::local_cache::LocalCache;
use memcache::Client as MemcachedClient;

// pub async fn sync_cache_to_memcached(
//     local_cache: Arc<Mutex<LocalCache>>,
//     memcached: MemcachedClient,
// ) {
//     let mut interval = interval(Duration::from_secs(60));

//     loop {
//         interval.tick().await;
//         let keys_to_sync: Vec<String>;

//         {
//             let mut cache = local_cache.lock().await;
//             keys_to_sync = cache.modified_keys.drain().collect();
//         }

//         for key in keys_to_sync {
//             let value;

//             {
//                 let cache = local_cache.lock().await;
//                 value = cache.get(&key).cloned();
//             }

//             if let Some(value) = value {
//                 if memcached.set(&key, value.as_bytes(), 0).is_ok() {
//                     let mut cache = local_cache.lock().await;
//                     cache.remove_synced_key(&key);
//                 } else {
//                     log::error!("Failed to sync key {} to Memcached", key);
//                 }
//             }
//         }
//     }
// }

// NOT TESTED
pub async fn sync_cache_to_memcached(
    local_cache: Arc<Mutex<LocalCache>>,
    memcached: MemcachedClient,
) {
    let mut interval = interval(Duration::from_secs(60));

    loop {
        interval.tick().await;

        let keys_to_sync: Vec<String>;

        {
            let mut cache = local_cache.lock().await;
            keys_to_sync = cache.modified_keys.drain().collect();
        }

        if keys_to_sync.is_empty() {
            continue;
        }

        // Use `task::spawn` to run operations concurrently
        let mut tasks = Vec::with_capacity(keys_to_sync.len());

        for key in keys_to_sync {
            let local_cache = local_cache.clone();
            let memcached = memcached.clone();

            // Spawn a task for each key
            tasks.push(task::spawn(async move {
                let value;

                {
                    let cache = local_cache.lock().await;
                    value = cache.get(&key).cloned();
                }

                if let Some(value) = value {
                    if memcached.set(&key, value.as_bytes(), 0).is_ok() {
                        let mut cache = local_cache.lock().await;
                        cache.remove_synced_key(&key);
                    } else {
                        log::error!("Failed to sync key {} to Memcached", key);
                    }
                }
            }));
        }

        // Wait for all tasks to complete
        for task in tasks {
            if let Err(err) = task.await {
                log::error!("Task failed: {:?}", err);
            }
        }
    }
}
