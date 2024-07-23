use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;

struct MarketCache {
    market_definition: Option<MarketDefinition>,
    tv: Option<f64>,
    runner_cache: Option<HashMap<String, RunnerCache>>,
}

struct MarketChange {
    id: String,
    img: Option<bool>,
    market_definition: Option<MarketDefinition>,
    tv: Option<f64>,
    rc: Option<Vec<RunnerChange>>,
}

struct MarketDefinition {
    status: String,
}

struct RunnerChange {
    id: String,
}

struct RunnerCache;

struct MarketCacheService;

impl MarketCacheService {
    async fn get_market_data(&self, id: &str) -> Option<MarketCache> {
        // Placeholder for actual implementation
        None
    }

    async fn remove_market_data(&self, id: &str) {
        // Placeholder for actual implementation
    }

    async fn set_market_data(&self, id: &str, market_cache: MarketCache) {
        // Placeholder for actual implementation
    }
}

    async fn decode_sub_image(
        market_subscription_message: JsonValue,
        currency_rate: f64,
    ) -> Result<HashMap<String, MarketCache>, Box<dyn std::error::Error>> {
        self.currency_rate = currency_rate;
        let mut market_caches = HashMap::new();

        if let Some(market_changes) = market_subscription_message
            .get("mc")
            .and_then(JsonValue::as_array)
        {
            for market_change_value in market_changes {
                let market_change: MarketChange =
                    serde_json::from_value(market_change_value.clone())?;
                let mut market_cache = self
                    .market_cache_service
                    .get_market_data(&market_change.id)
                    .await;

                if market_change.img.unwrap_or(false) && market_cache.is_some() {
                    self.market_cache_service
                        .remove_market_data(&market_change.id)
                        .await;
                }

                market_cache = self
                    .market_cache_service
                    .get_market_data(&market_change.id)
                    .await;

                if market_cache.is_none() {
                    let mut market = self.create_market_cache(&market_cache, &market_change);

                    if let Some(market_definition) = &market_change.market_definition {
                        market.market_definition = Some(market_definition.clone());
                    }

                    if let Some(tv) = market_change.tv {
                        market.tv = Some(self.convert_currency(tv));
                    }

                    self.market_cache_service
                        .set_market_data(&market_change.id, market.clone())
                        .await;
                    market_caches.insert(market_change.id.clone(), market);
                } else {
                    let market_cache = market_cache.as_mut().unwrap();

                    if let Some(market_definition) = &market_change.market_definition {
                        market_cache.market_definition = Some(market_definition.clone());
                    }

                    if let Some(tv) = market_change.tv {
                        market_cache.tv = Some(self.convert_currency(tv));
                    }

                    let mut runner_caches = HashMap::new();
                    if let Some(runner_changes) = &market_change.rc {
                        for runner_change in runner_changes {
                            if let Some(runner_cache_map) = &mut market_cache.runner_cache {
                                if let Some(runner_cache) = runner_cache_map.get(&runner_change.id)
                                {
                                    let runner_update = self
                                        .market_cache_update_runner(runner_cache, runner_change);
                                    runner_caches.insert(runner_change.id.clone(), runner_update);
                                }
                            }
                        }
                    }

                    if !runner_caches.is_empty() {
                        if let Some(runner_cache_map) = &mut market_cache.runner_cache {
                            runner_cache_map.extend(runner_caches);
                        }
                    }

                    if market_cache
                        .market_definition
                        .as_ref()
                        .map_or(false, |d| d.status == "CLOSED")
                    {
                        self.market_cache_service
                            .set_market_data(&market_change.id, market_cache.clone())
                            .await;
                    }

                    market_caches.insert(market_change.id.clone(), market_cache.clone());
                }
            }
        }

        Ok(market_caches)
    }

    fn create_market_cache(
        &self,
        market_cache: &Option<MarketCache>,
        market_change: &MarketChange,
    ) -> MarketCache {
        // Placeholder for actual implementation
        MarketCache {
            market_definition: None,
            tv: None,
            runner_cache: None,
        }
    }

    fn convert_currency(&self, tv: f64) -> f64 {
        // Placeholder for actual implementation
        tv * self.currency_rate
    }

    fn market_cache_update_runner(
        &self,
        runner_cache: &RunnerCache,
        runner_change: &RunnerChange,
    ) -> RunnerCache {
        // Placeholder for actual implementation
        runner_cache.clone()
    }
}

#[tokio::main]
async fn main() {
    let market_cache_service = MarketCacheService;
    let mut decode_market_update_service = DecodeMarketUpdateService {
        market_cache_service,
        currency_rate: 1.0,
    };

    let market_subscription_message = serde_json::json!({
        "mc": [
            {
                "id": "1",
                "img": true,
                "marketDefinition": {
                    "status": "OPEN"
                },
                "tv": 100.0,
                "rc": [
                    {
                        "id": "101"
                    }
                ]
            }
        ]
    });

    let result = decode_market_update_service
        .decode_sub_image(market_subscription_message, 1.2)
        .await;

    match result {
        Ok(market_caches) => {
            for (key, value) in market_caches {
                println!("Market ID: {}, Market Cache: {:?}", key, value);
            }
        }
        Err(err) => {
            eprintln!("Error: {:?}", err);
        }
    }
}
