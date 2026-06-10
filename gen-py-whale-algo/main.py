import os
import json
import random
import time
from confluent_kafka import Producer

def main():
    print("[BOOT] Initializing High-Impact Python Whale Algo Node...")

    # Kafka Configuration pointing to internal broker cluster mesh network
    conf = {
        'bootstrap.servers': 'hft-kafka-broker:29092',
        'client.id': 'python-whale-producer'
    }
    producer = Producer(conf)

    # Ingest baseline data arrays metrics mapping records safely
    config_path = "/app/config/portfolio_bootstrap.json"
    if not os.path.exists(config_path):
        print(f"[CRITICAL ERROR] Baseline data file missing at {config_path}")
        return

    with open(config_path, 'r') as f:
        portfolio = json.load(f)

    print(f"[SUCCESS] Python Whale Algo Online. Tracking {len(portfolio)} vectors. Standing by...")

    topic = "market-ticks"

    idx = 0
    while True:
        # Whales trade less frequently but hit multiple assets
        time.sleep(random.randint(15, 20))

        # Cycle through ALL tickers to ensure coverage + some randomness
        if random.random() < 0.6:
            stock_idx = random.randint(0, len(portfolio) - 1)
        else:
            stock_idx = idx
            idx = (idx + 1) % len(portfolio)

        stock = portfolio[stock_idx].copy()
        print(f"[💥 WHALE ALERT] Executing Institutional Raid Vector on Ticker: {stock['ticker']}")

        # Determine raid direction: 50% chance of massive accumulation (+) or massive liquidation (-)
        raid_direction = 1 if random.random() > 0.5 else -1
        impact_pct = random.uniform(10.0, 25.0) * raid_direction

        # Mutate price structure parameters radically
        new_price = round(stock['today_unit_price'] * (1 + (impact_pct / 100.0)), 2)
        if new_price > 1.0 and new_price < 50000.0:
            stock['today_unit_price'] = new_price
        elif new_price <= 1.0:
            stock['today_unit_price'] = 1.0
        else:
            stock['today_unit_price'] = 50000.0
        stock['total_price'] = round(stock['sum_qty'] * stock['today_unit_price'], 2)
        stock['cagr'] = round(stock['cagr'] + (impact_pct * 0.5), 1)

        if stock['today_unit_price'] > stock.get('intraday_high', 0.0):
            stock['intraday_high'] = stock['today_unit_price']
        else:
            # Contract high down toward 5% above current price
            target_high = round(stock['today_unit_price'] * 1.02, 2)
            if stock.get('intraday_high', target_high) > target_high:
                stock['intraday_high'] = target_high

        if stock['today_unit_price'] < stock.get('intraday_low', stock['today_unit_price']):
            stock['intraday_low'] = stock['today_unit_price']
        else:
            # Contract low up toward 2% below current price
            target_low = round(stock['today_unit_price'] * 0.98, 2)
            if stock.get('intraday_low', target_low) < target_low:
                stock['intraday_low'] = target_low

        # Percentage-based volume impact (±30%) — preserves per-stock scale
        vol_impact = random.uniform(-0.3, 0.3)
        stock['volume'] = max(100, int(stock.get('volume', 100000) * (1.0 + vol_impact)))
        stock['event_timestamp'] = int(time.time() * 1000)

        # Write back so next whale trade builds on current state, not bootstrap
        portfolio[stock_idx]['today_unit_price'] = stock['today_unit_price']
        portfolio[stock_idx]['total_price'] = stock['total_price']
        portfolio[stock_idx]['cagr'] = stock['cagr']
        portfolio[stock_idx]['intraday_high'] = stock['intraday_high']
        portfolio[stock_idx]['intraday_low'] = stock['intraday_low']
        portfolio[stock_idx]['volume'] = stock['volume']

        payload = json.dumps(stock)
        producer.produce(topic, key=stock['ticker'], value=payload)
        producer.flush()

        print(f"[SUCCESS] Whale Shock Delivered. Ticker: {stock['ticker']} moved {impact_pct:.2f}%")

if __name__ == "__main__":
    main()

