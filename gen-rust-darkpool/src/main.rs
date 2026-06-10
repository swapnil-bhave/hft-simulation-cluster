use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde::{Deserialize, Serialize};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::sleep;

#[derive(Serialize, Deserialize, Clone)]
struct StockData {
    ticker: String,
    today_unit_price: f64,
    total_price: f64,
    sum_qty: i64,
    cagr: f64,
    intraday_high: f64,
    intraday_low: f64,
    volume: i64,
    #[serde(default)]
    event_timestamp: i64,
}

#[tokio::main]
async fn main() {
    println!("[BOOT] Rust Darkpool Generator Initializing...");

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", "hft-kafka-broker:29092")
        .set("message.timeout.ms", "5000")
        .create()
        .expect("Producer creation error");

    // Load bootstrap to get tickers
    let data = std::fs::read_to_string("/app/config/portfolio_bootstrap.json")
        .expect("Unable to read config");
    let mut portfolio: Vec<StockData> = serde_json::from_str(&data).expect("JSON parse error");

    println!("[SUCCESS] Rust Darkpool Online. Firing Block Trades...");

    let mut round_robin = 0usize;
    loop {
        // Use round-robin + random to ensure all stocks get coverage
        let idx = if rand::random::<f64>() < 0.7 {
            rand::random::<usize>() % portfolio.len()
        } else {
            round_robin = (round_robin + 1) % portfolio.len();
            round_robin
        };

        let mut stock = portfolio[idx].clone();

        // Darkpool Logic: Sudden volume surge and price volatility
        let block_volume = (rand::random::<i64>() % 1000) + 500;
        stock.sum_qty += block_volume;

        let pct = (rand::random::<f64>() - 0.5) * 1.0; // ±0.5% per darkpool trade
        let new_price = stock.today_unit_price * (1.0 + pct / 100.0);

        // Keep price within reasonable bounds
        if new_price > 1.0 && new_price < 50000.0 {
            stock.today_unit_price = new_price;
        } else if new_price <= 1.0 {
            stock.today_unit_price = 1.0;
        } else {
            stock.today_unit_price = 50000.0;
        }

        // Update High/Low - track range and expand dynamically
        if stock.today_unit_price > stock.intraday_high {
            stock.intraday_high = stock.today_unit_price;
        } else {
            let target_high = stock.today_unit_price * 1.02;
            if stock.intraday_high > target_high {
                stock.intraday_high = target_high;
            }
        }

        if stock.today_unit_price < stock.intraday_low {
            stock.intraday_low = stock.today_unit_price;
        } else {
            let target_low = stock.today_unit_price * 0.98;
            if stock.intraday_low < target_low {
                stock.intraday_low = target_low;
            }
        }

        stock.total_price = stock.sum_qty as f64 * stock.today_unit_price;
        // Percentage-based delta (±2%, mean 0) — preserves per-stock volume scale
        let vol_pct = (rand::random::<f64>() * 0.04) - 0.02;
        let vol_delta = (stock.volume as f64 * vol_pct) as i64;
        let vol_delta = if vol_delta == 0 { 1 } else { vol_delta };
        if stock.volume + vol_delta > 0 {
            stock.volume += vol_delta;
        }
        stock.event_timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64;

        portfolio[idx].intraday_high = stock.intraday_high;
        portfolio[idx].intraday_low = stock.intraday_low;
        portfolio[idx].today_unit_price = stock.today_unit_price;
        portfolio[idx].volume = stock.volume;

        let payload = match serde_json::to_string(&stock) {
            Ok(p) => p,
            Err(e) => {
                eprintln!("[SERIALIZE ERROR] Failed to serialize stock {}: {}", stock.ticker, e);
                continue;
            }
        };

        match producer.send(
            FutureRecord::to("market-ticks")
                .payload(&payload)
                .key(&stock.ticker),
            Duration::from_secs(5),
        ).await {
            Ok(_) => {},
            Err((e, _)) => eprintln!("[PRODUCE ERROR] Failed to send {}: {}", stock.ticker, e),
        }

        // Darkpool trades are less frequent but heavier
        sleep(Duration::from_millis(2000)).await;
    }
}

