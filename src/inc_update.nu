pub mod history;
pub mod merge_cache;

use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Error, Value};
use std::fmt;

#[derive(Deserialize, Debug)]
struct Exchange {
    #[serde(rename = "abp")]
    available_back_prices: Vec<f64>,
    #[serde(rename = "abs")]
    available_back_sizes: Vec<f64>,
    #[serde(rename = "alp")]
    available_lay_prices: Option<Vec<f64>>,
    #[serde(rename = "als")]
    available_lay_sizes: Option<Vec<f64>>,
}

impl Serialize for Exchange {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut state = serializer.serialize_struct("Exchange", 4)?;
        state.serialize_field("abp", &self.available_back_prices)?;
        state.serialize_field("abs", &self.available_back_sizes)?;
        if let Some(ref alp) = self.available_lay_prices {
            state.serialize_field("alp", alp)?;
        }
        if let Some(ref als) = self.available_lay_sizes {
            state.serialize_field("als", als)?;
        }
        state.end()
    }
}

#[derive(Serialize, Deserialize, Debug)]
struct Runner {
    #[serde(rename = "id")]
    runner_id: i64,
    // #[serde(rename = "h")]
    // handicap: i32,
    // #[serde(rename = "st")]
    // status: i32,
    // #[serde(rename = "af")]
    // adjustment_factor: i32,
    // #[serde(rename = "tm")]
    // total_matched: i32,
    // #[serde(rename = "rd")]
    // removal_date: String,
    // #[serde(rename = "ex")]
    // exchange: Exchange,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Market {
    #[serde(rename = "id")]
    market_id: String,
    #[serde(rename = "st")]
    status: Option<i32>,
    // #[serde(rename = "bd")]
    // bet_delay: i32,
    // #[serde(rename = "ipl")]
    // in_play: bool,
    // #[serde(rename = "nw")]
    // number_of_winners: i32,
    // #[serde(rename = "nar")]
    // number_of_active_runners: i32,
    // #[serde(rename = "cm")]
    // complete: bool,
    // #[serde(rename = "rv")]
    // removed: bool,
    #[serde(rename = "rc")]
    runners: Option<Vec<Runner>>,
}

impl fmt::Display for Market {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut parts = Vec::new();

        parts.push(format!("\"id\": {}", self.market_id));
        // parts.push(format!("\"bd\": {}", self.bet_delay));
        // parts.push(format!("\"ipl\": {}", self.in_play));
        // parts.push(format!("\"nw\": {}", self.number_of_winners));
        // parts.push(format!("\"nar\": {}", self.number_of_active_runners));
        // parts.push(format!("\"cm\": {}", self.complete));
        // parts.push(format!("\"rv\": {}", self.removed));
        // Only include `spn` if it's `Some`
        if let Some(rc) = &self.runners {
            parts.push(format!(
                "\"rc\": [{}]",
                rc.iter()
                    .map(|r| r.to_string())
                    .collect::<Vec<_>>()
                    .join(", ") // .map(|runner_cache| format!("{}", rc))
                                //             .collect::<Vec<_>>()
                                //             .join(", "),
            ));
        }

        // parts.push(format!(
        //     "[{}]",
        //     self.runners
        //         .iter()
        //         .map(|r| r.to_string())
        //         .collect::<Vec<_>>()
        //         .join(", ")
        // ));
        // Only include `ltp` if it's `Some`
        // if let Some(status) = self.status {
        //     parts.push(format!("\"status\": {}", status));
        // }
        // Join all parts with commas and wrap in braces
        write!(f, "{{{}}}", parts.join(", "))

        // write!(f, "{{\"id\": \"{}\", \"st\": {}, \"bd\": {}, \"ipl\": {}, \"nw\": {}, \"nar\": {}, \"cm\": {}, \"rv\": {}, \"r\": {}}}",
        //        self.market_id, self.status, self.bet_delay, self.in_play,
        //        self.number_of_winners, self.number_of_active_runners,
        //        self.complete, self.removed,
        //        format!("[{}]", self.runners.iter().map(|r| r.to_string()).collect::<Vec<_>>().join(", ")))
    }
}

impl fmt::Display for Runner {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut parts = Vec::new();

        parts.push(format!("\"id\": {}", self.runner_id));
        // parts.push(format!("\"st\": {}", self.status));
        // parts.push(format!("\"ipl\": {}", self.in_play));
        // parts.push(format!("\"nw\": {}", self.number_of_winners));
        // parts.push(format!("\"nar\": {}", self.number_of_active_runners));
        // parts.push(format!("\"cm\": {}", self.complete));
        // parts.push(format!("\"rv\": {}", self.removed));
        // Only include `spn` if it's `Some`

        // parts.push(format!(
        //     "[{}]",
        //     self.runners
        //         .iter()
        //         .map(|r| r.to_string())
        //         .collect::<Vec<_>>()
        //         .join(", ")
        // ));
        // Only include `ltp` if it's `Some`
        // if let Some(status) = self.status {
        //     parts.push(format!("\"status\": {}", status));
        // }
        // Join all parts with commas and wrap in braces
        write!(f, "{{{}}}", parts.join(", "))
        // write!(f, "{{\"id\": {}, \"h\": {}, \"st\": {}, \"af\": {}, \"tm\": {}, \"rd\": \"{}\", \"ex\": {}}}",
        //        self.runner_id, self.handicap, self.status, self.adjustment_factor,
        //        self.total_matched, self.removal_date, self.exchange)
    }
}

impl fmt::Display for Exchange {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut result = format!(
            "{{\"abp\": {:?}, \"abs\": {:?}",
            self.available_back_prices, self.available_back_sizes
        );
        if let Some(ref alp) = self.available_lay_prices {
            result.push_str(&format!(", \"alp\": {:?}", alp));
        }
        if let Some(ref als) = self.available_lay_sizes {
            result.push_str(&format!(", \"als\": {:?}", als));
        }
        result.push('}');
        write!(f, "{}", result)
    }
}

fn preprocess_json(json_str: &str) -> String {
    let json_value: Value = serde_json::from_str(json_str).unwrap();
    let json_str = json_value.to_string();
    json_str
        .replace("\"NaN\"", "null")
        .replace("\"Infinity\"", "null")
        .replace("\"-Infinity\"", "null")
}

pub fn getMarket(data: String) -> Result<Market, Error> {
    let clean_data = preprocess_json(&data);
    match serde_json::from_str::<Market>(&clean_data) {
        Ok(market) => {
            // println!("{}", market_cache);
            Ok(market)
        }
        Err(e) => {
            println!("Failed to deserialize JSON: {}", e);
            Err(e)
        }
    }
}

fn main() {
    // {"id":"1.230805173","rc":[{"atb":[[1.94,0],[1.96,0],[1.92,0]],"batb":[[8,0,0],[7,0,0],[6,0,0],[5,1.01,8.43],[4,1.02,508],[3,1.04,1.27],[2,1.85,7.75],[1,1.88,6.68],[0,1.93,4.34]],"bdatb":[[0,1.93,4.34],[1,1.88,6.68],[2,1.85,7.75],[3,1.04,1.27],[4,1.02,508],[5,1.01,8.43],[6,0,0],[7,0,0],[8,0,0]],"id":61076354}]}"#;
    let json_data = r#"
    {"id":"1.230792488","marketDefinition":{"betDelay":1,"bettingType":"ODDS","bspMarket":true,"bspReconciled":true,"complete":true,"countryCode":"AU","crossMatching":true,"discountAllowed":true,"eventId":"33423734","eventTypeId":"7","inPlay":true,"marketBaseRate":7,"marketTime":"2024-07-19T12:26:00.000Z","marketType":"WIN","numberOfActiveRunners":6,"numberOfWinners":1,"openDate":"2024-07-19T07:09:00.000Z","persistenceEnabled":true,"priceLadderDefinition":{"type":"CLASSIC"},"raceType":"Harness","regulators":["MR_INT"],"runners":[{"adjustmentFactor":51.585,"bsp":2.06,"id":8150731,"sortPriority":1,"status":"ACTIVE"},{"adjustmentFactor":1.031,"bsp":121.75533210742566,"id":71405574,"sortPriority":2,"status":"ACTIVE"},{"adjustmentFactor":12.552,"bsp":4.4,"id":71620985,"sortPriority":3,"status":"ACTIVE"},{"adjustmentFactor":18.594,"bsp":12.654384820290726,"id":70458131,"sortPriority":4,"status":"ACTIVE"},{"adjustmentFactor":12.552,"bsp":8.4,"id":10494902,"sortPriority":5,"status":"ACTIVE"},{"adjustmentFactor":3.686,"bsp":14.265534554233795,"id":17207660,"sortPriority":6,"status":"ACTIVE"}],"runnersVoidable":false,"status":"SUSPENDED","suspendTime":"2024-07-19T12:26:00.000Z","timezone":"Australia/Queensland","turnInPlayEnabled":true,"venue":"Albion Park","version":6027907297}}"#;

    // {
    //     "id": "1.230828904",
    //     "st": 2,
    //     "bd": 0,
    //     "ipl": false,
    //     "nw": 1,
    //     "nar": 3,
    //     "cm": true,
    //     "rv": false,
    //     "r": [
    //         {
    //             "id": 2152,
    //             "h": 0,
    //             "st": 2,
    //             "af": 0,
    //             "tm": 0,
    //             "rd": "2024-07-20T14:00:00.000Z",
    //             "ex": {
    //                 "abp": [
    //                     5.5,
    //                     4.8,
    //                     4.5,
    //                     1.04,
    //                     1.03,
    //                     1.02,
    //                     1.01
    //                 ],
    //                 "abs": [
    //                     2,
    //                     2.66,
    //                     2.89,
    //                     168.39,
    //                     168.43,
    //                     170.5,
    //                     327.71
    //                 ]
    //             }
    //         },
    //         {
    //             "id": 58805,
    //             "h": 0,
    //             "st": 2,
    //             "af": 0,
    //             "tm": 0,
    //             "rd": "2024-07-20T14:00:00.000Z",
    //             "ex": {
    //                 "abp": [
    //                     4,
    //                     3.5,
    //                     3.35,
    //                     1.03,
    //                     1.01
    //                 ],
    //                 "abs": [
    //                     2,
    //                     3.64,
    //                     3.87,
    //                     2,
    //                     1
    //                 ],
    //                 "alp": [
    //                     950
    //                 ],
    //                 "als": [
    //                     2.2
    //                 ]
    //             }
    //         },
    //         {
    //             "id": 7394884,
    //             "h": 0,
    //             "st": 2,
    //             "af": 0,
    //             "tm": 0,
    //             "rd": "2024-07-20T14:00:00.000Z",
    //             "ex": {
    //                 "abp": [
    //                     1.54,
    //                     1.3,
    //                     1.27,
    //                     1.04,
    //                     1.03,
    //                     1.02,
    //                     1.01
    //                 ],
    //                 "abs": [
    //                     9.01,
    //                     9.98,
    //                     10.05,
    //                     168.39,
    //                     168.43,
    //                     170.5,
    //                     327.71
    //                 ],
    //                 "alp": [
    //                     10.5,
    //                     1.96
    //                 ],
    //                 "als": [
    //                     3.37,
    //                     24.37
    //                 ]
    //             }
    //         }
    //     ]
    // }"#;

    let clean_data = json_data; //preprocess_json(json_data);
    let market = match getMarket(clean_data.clone().to_owned()) {
        Ok(mc) => {
            println!("Input Market {}", clean_data);
            println!("Inc Market {}", mc);
        }
        Err(err) => {
            println!("{}", &clean_data);
            println!("Error {}", err);
        }
    };

    // let market: Market = serde_json::from_str(json_data).unwrap();
    // println!("{}", market);
}
