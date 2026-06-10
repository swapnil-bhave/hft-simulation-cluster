import json
import mysql.connector
import time
from confluent_kafka import Consumer

db_config = {
    'host': 'mysql-database',
    'user': 'root',
    'password': 'root_hft_password',
    'database': 'hft_historian_db'
}

kafka_config = {
    'bootstrap.servers': 'hft-kafka-broker:29092',
    'group.id': 'db-historian-group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False
}

def connect_db(retries=10, delay_sec=3):
    for attempt in range(1, retries + 1):
        try:
            return mysql.connector.connect(**db_config)
        except mysql.connector.errors.InterfaceError as e:
            if attempt == retries:
                raise
            print(f"[RETRY {attempt}/{retries}] MySQL connection failed, retrying in {delay_sec}s...")
            time.sleep(delay_sec)

def ensure_ticker_exists(cursor, ticker):
    sql = "INSERT IGNORE INTO portfolio_static (ticker, company_name) VALUES (%s, %s)"
    cursor.execute(sql, (ticker, f"Stock {ticker}"))

def main():
    print("[BOOT] Starting Dynamic Portfolio DB Historian Service...")
    db = connect_db()
    cursor = db.cursor()
    consumer = Consumer(kafka_config)
    consumer.subscribe(['market-ticks'])

    batch = []
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None: continue
            if msg.error():
                print(f"[WARN] Consumer error: {msg.error()}")
                continue

            try:
                data = json.loads(msg.value().decode('utf-8'))
            except (json.JSONDecodeError, UnicodeDecodeError) as e:
                print(f"[WARN] Failed to parse message: {e}")
                continue

            ticker = data.get('ticker', 'UNK')
            try:
                ensure_ticker_exists(cursor, ticker)
            except Exception as e:
                print(f"[WARN] Failed to ensure ticker {ticker} exists: {e}")

            batch.append((
                ticker,
                data.get('today_unit_price', 0.0),
                data.get('total_price', 0.0),
                data.get('sum_qty', 0),
                data.get('cagr', 0.0),
                data.get('intraday_high', 0.0),
                data.get('intraday_low', 0.0),
                data.get('volume', 0),
                data.get('event_timestamp', 0)
            ))

            if len(batch) >= 100:
                try:
                    sql = """INSERT INTO market_ticks_ledger
                             (ticker, today_unit_price, total_price, sum_qty, cagr, intraday_high, intraday_low, volume, event_timestamp)
                             VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)"""
                    cursor.executemany(sql, batch)
                    db.commit()
                    consumer.commit()
                    print(f"[SUCCESS] Batch of {len(batch)} records committed to DB")
                    batch = []
                except mysql.connector.errors.OperationalError as e:
                    print(f"[ERROR] DB operation failed: {e}, attempting reconnect...")
                    try:
                        db.close()
                    except:
                        pass
                    db = connect_db()
                    cursor = db.cursor()
                    continue
    except KeyboardInterrupt:
        print("[SIGNAL] Received interrupt signal")
    finally:
        if batch:
            try:
                sql = """INSERT INTO market_ticks_ledger
                         (ticker, today_unit_price, total_price, sum_qty, cagr, intraday_high, intraday_low, volume, event_timestamp)
                         VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)"""
                cursor.executemany(sql, batch)
                db.commit()
                consumer.commit()
                print(f"[SUCCESS] Final batch of {len(batch)} records committed")
            except Exception as e:
                print(f"[ERROR] Failed to commit final batch: {e}")
        try:
            consumer.close()
            db.close()
        except:
            pass

if __name__ == "__main__":
    main()
