const fs = require('fs');
const { Kafka } = require('kafkajs');

console.log("[BOOT] Initializing Node.js Macro Burst Generator Node...");

// 1. Initialize High-Speed Kafka Client with Resilient Connection Overrides
const kafka = new Kafka({
  clientId: 'node-macro-burst',
  brokers: ['hft-kafka-broker:29092'],
  retry: {
    initialRetryTime: 300, // Wait 300ms before first retry
    retries: 20           // Retry up to 20 times to survive Kafka broker boot delays
  }
});
const producer = kafka.producer();

// 2. Load Shared Configuration Schema
const rawData = fs.readFileSync('/app/config/portfolio_bootstrap.json', 'utf8');
let portfolio = JSON.parse(rawData);

async function sendWithRetry(producer, messages, maxRetries = 5, delayMs = 1000) {
  for (let attempt = 1; attempt <= maxRetries; attempt++) {
    try {
      await producer.send({
        topic: 'market-ticks',
        messages: messages
      });
      return;
    } catch (err) {
      if (attempt === maxRetries) {
        throw err;
      }
      console.warn(`[RETRY ${attempt}/${maxRetries}] Kafka send failed, retrying in ${delayMs}ms...`);
      await new Promise(resolve => setTimeout(resolve, delayMs));
      delayMs *= 1.5;
    }
  }
}

async function run() {
  await producer.connect();
  console.log("[SUCCESS] Node.js Macro Burst Connected to Kafka Mesh. Standing by for market shock...");

  while (true) {
    const quietPeriod = Math.floor(Math.random() * 5000) + 10000;
    await new Promise(resolve => setTimeout(resolve, quietPeriod));

    console.log("\n[💥 MACRO BURST TRIGGERED] Unleashing Synchronized Market Shock Event!");
    const marketDirection = (Math.random() * 16) - 8;

    const messages = portfolio.map((stock, i) => {
      const s = { ...stock };

      const multiplier = 1 + (marketDirection / 100) + ((Math.random() * 4 - 2) / 100);
      let newPrice = parseFloat((s.today_unit_price * multiplier).toFixed(2));
      if (newPrice > 1.0 && newPrice < 50000.0) {
        s.today_unit_price = newPrice;
      } else if (newPrice <= 1.0) {
        s.today_unit_price = 1.0;
      } else {
        s.today_unit_price = 50000.0;
      }
      s.total_price = parseFloat((s.sum_qty * s.today_unit_price).toFixed(2));
      s.cagr = parseFloat((s.cagr + (Math.random() * 10 - 5)).toFixed(1));

      if (s.today_unit_price > s.intraday_high) {
        s.intraday_high = s.today_unit_price;
      } else {
        // Contract high down toward 5% above current price
        const targetHigh = parseFloat((s.today_unit_price * 1.02).toFixed(2));
        if (s.intraday_high > targetHigh) {
          s.intraday_high = targetHigh;
        }
      }
      if (s.today_unit_price < s.intraday_low) {
        s.intraday_low = s.today_unit_price;
      } else {
        // Contract low up toward 2% below current price
        const targetLow = parseFloat((s.today_unit_price * 0.98).toFixed(2));
        if (s.intraday_low < targetLow) {
          s.intraday_low = targetLow;
        }
      }
      // Preserve per-stock volume scale — Node bursts affect price, not volume
      s.volume = portfolio[i].volume;
      s.event_timestamp = Date.now();

      // Write back only H/L so the band evolves correctly across bursts.
      // Price is NOT written back — each burst applies the market direction to the
      // bootstrap price so consecutive negative bursts don't compound and collapse prices.
      portfolio[i].intraday_high = s.intraday_high;
      portfolio[i].intraday_low = s.intraday_low;

      return {
        key: s.ticker,
        value: JSON.stringify(s)
      };
    });

    try {
      await sendWithRetry(producer, messages);
      console.log(`[SUCCESS] Systemic Macro Burst Payload Delivered across ${messages.length} vectors.`);
    } catch (err) {
      console.error("[ERROR] Failed to send burst after retries:", err);
    }
  }
}

run().catch(err => {
  console.error("[CRITICAL ERROR] Node.js Runtime Cluster Failure:", err);
  process.exit(1);
});
