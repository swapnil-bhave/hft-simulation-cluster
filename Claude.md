# 🤖 HFT SIMULATION CLUSTER — Claude Context Document

> Maintained as AI-assistant context injection. Keep this updated before every Claude session.
> Human-readable documentation lives in README.md.

---

## 1. Project Identity

| Field | Value |
|---|---|
| **Name** | hft-simulation-cluster |
| **Goal** | Simulate an institutional HFT cluster on WSL2 using a containerised polyglot pipeline |
| **Architecture** | 4 Kafka producers → Apache Kafka → C++ delta-render engine → ANSI terminal + MySQL historian |
| **Platform** | WSL2 (Linux 6.6) · Docker bridge network `hft-core-mesh` |
| **Status** | ✅ Fully operational — all 8 containers running |

---

## 2. Container Inventory (docker-compose service → container name)

| Service Key | Container Name | Language | Port | Role |
|---|---|---|---|---|
| `infra-broker-hub` | `hft-kafka-broker` | Kafka 7.5.0 | `:29092` internal · `:9094` host | Message broker (KRaft, no ZooKeeper) |
| `mysql-database` | `hft-mysql-database` | MySQL 8.0 | `:3306` | Time-series tick storage |
| `engine-cpp-core` | `hft-cpp-render-engine` | C++20 | `:9999` TCP | ANSI delta-renderer — view via `nc localhost 9999` |
| `gen-go-hft-scalper` | `hft-go-scalper` | Go 1.21 | — | 10-goroutine HFT price flash producer |
| `gen-rust-darkpool` | `hft-rust-darkpool` | Rust 1.85 (Ed.2024) | — | Tokio async dark-pool block trade producer |
| `gen-node-macro-burst` | `hft-node-burst` | Node.js 18 | — | Synchronised macro shock producer |
| `gen-py-whale-algo` | `hft-python-whale` | Python 3.10 | — | Institutional whale liquidation/accumulation producer |
| `service-db-historian` | `hft-db-historian` | Python 3.10 | — | Kafka consumer → bulk MySQL INSERT (batch 100) |

All containers share `hft-core-mesh` Docker bridge. Inter-container Kafka address: `hft-kafka-broker:29092`.

---

## 3. Data Flow

```
portfolio_bootstrap.json  ──seeds──▶  [ Go · Rust · Node · Python ]
                                              │  produce
                                              ▼  topic: market-ticks
                                       Apache Kafka (hft-kafka-broker)
                                        │                    │
                                   consume                consume
                                        │                    │
                              C++ Render Engine       DB Historian
                              (hft-cpp-render-engine) (hft-db-historian)
                                        │                    │
                                   TCP :9999            MySQL INSERT
                                        │                    │
                              nc localhost 9999         hft-mysql-database
                              (ANSI live dashboard)     (hft_historian_db)
```

---

## 4. Display Format (engine-cpp-core/src/main.cpp)

### Terminal Dashboard Layout (viewed via `nc localhost 9999`)

```
Row 1:  === HIGH-FREQUENCY DELTA-RENDER PORTFOLIO STREAM SYSTEM ===
Row 2:  TICKER      |  Portfolio₹ |   CAGR% |       CMP |   dATH% |   DayHigh |   DayLow |       Volume
Row 3:  ─────────────────────────────────────────────────────────────── (97 dashes)
Row 4+: <live data rows, one per stock, absolute cursor-positioned>
```

### Column Definitions

| Column | Source Field | Width | Color Logic |
|---|---|---|---|
| TICKER | `ticker` (char[32]) | 11 left | — |
| Portfolio₹ | `total_price` (sum_qty × CMP) | 11 | GREEN ↑ / RED ↓ |
| CAGR% | `cagr` | 7 | GREEN ↑ / RED ↓ |
| CMP | `today_unit_price` | 9 | GREEN ↑ / RED ↓ |
| dATH% | `(ath − cmp) / ath × 100` | 8 | GREEN when shrinking (recovering to ATH) · RED when growing |
| DayHigh | `intraday_high` | 9 | GREEN ↑ / RED ↓ |
| DayLow | `intraday_low` | 9 | GREEN ↑ / RED ↓ |
| Volume | `volume` | 12 | GREEN ↑ / RED ↓ |

### Rendering Engine Key Details

- `START_ROW = 4` — rows 1-3 are title + header + separator; data starts row 4
- **Absolute cursor positioning** (`\033[row;1H`) used for every row (initial paint + delta updates) — prevents scroll-induced ghost rows
- **`\033[J`** sent after last row on new client connect — erases all ghost rows below portfolio
- **`\033[?25l`** hides terminal cursor on connect; **`\033[?25h`** restores on disconnect
- **`\033[K`** clears to end of line on every delta update
- Delta updates carry **no trailing `\n`** — prevents accidental terminal scroll
- Colored output built field-by-field (no find/replace on strings)

---

## 5. Generator Volume Scaling (all generators — today's fix)

| Generator | Old behaviour | New behaviour |
|---|---|---|
| `gen-go-hft-scalper` | Fixed ±85K absolute delta | ±2% of current volume (percentage-based) |
| `gen-rust-darkpool` | Fixed ±5M absolute delta | ±2% of current volume |
| `gen-node-macro-burst` | Overwrote with random 1–5M | Preserves per-stock volume (no change on burst) |
| `gen-py-whale-algo` | Fixed random 10–25M | ±30% of current volume |

**Why:** Fixed absolute deltas destroyed per-stock volume scale (e.g. a 410-share micro-cap was getting the same volume delta as a 30M-share large-cap).

---

## 6. Portfolio Data (portfolio_bootstrap.json)

- **31 Indian equities** across sectors (Adani, HDFC, Infosys, TCS, Reliance etc.)
- Fields used by C++ engine: `ticker`, `sum_qty`, `total_price`, `cagr`, `today_unit_price`, `ath`, `intraday_high`, `intraday_low`, `volume`
- `ath` (All-Time High) added for all 31 stocks — drives the `dATH%` display column
- Currency: **Indian Rupee (₹)** — displayed via UTF-8 `\xe2\x82\xb9` in C++ to avoid snprintf byte-count misalignment

---

## 7. Build & Run Commands

```bash
# Full teardown + volume flush
docker compose down --volumes --remove-orphans

# Purge build cache (run before any breaking code change)
docker builder prune -a -f
docker image prune -f

# Full parallel rebuild from scratch
docker compose up -d --build

# Hot-reload a single service (e.g. after editing main.cpp)
docker compose build --no-cache engine-cpp-core
docker compose up -d engine-cpp-core

# View live dashboard
nc localhost 9999

# Check all containers
docker compose ps
```

---

## 8. Known Issues & Resolutions

| Error | Cause | Fix |
|---|---|---|
| `./main.go:35:19: undefined: kafka` | Outdated Go module namespace | Use `github.com/confluentinc/confluent-kafka-go/kafka` |
| `[json.exception.type_error.302] type must be number, but is null` | Payload drops keys or camelCase/snake_case mismatch | Use `safe_get_flexible()` dual-key parser in C++ |
| `Failed to resolve 'kafka-broker:29092'` | Container DNS race on startup | Add `depends_on: infra-broker-hub: condition: service_healthy` |
| Ghost rows at bottom of terminal | Initial paint used sequential `\n` writes; scroll shifted absolute-position delta updates | All rows use `\033[row;1H` absolute positioning + `\033[J` on connect |
| `[DELIVERY ERROR] Local: Queue full` | Go Kafka producer Events() channel not drained | Goroutine continuously drains `producer.Events()` |

---

## 9. What You Want From Claude

1. **Enforce schema parity** — lowercase JSON tags across Go (`json:"key"`), Python, Node.js to match C++ case-sensitive unmarshalling.
2. **Maintain stack memory safety** — `market_structures.hpp` uses explicit `char ticker[32]` bounds; never expand without adjusting snprintf limits.
3. **Prevent line-wrap** — keep `format_portfolio_row()` output under 97 display characters (current separator width).
4. **Preserve volume scale** — always use percentage-based deltas, never fixed absolute values.
5. **UTF-8 awareness** — `₹` is 3 bytes but 1 display char; avoid `snprintf %Ns` padding for any multi-byte Unicode in C++.

---

## 10. Constraints

| Constraint | Value |
|---|---|
| Host port: C++ engine | `:9999` (TCP, raw ANSI stream) |
| Host port: Kafka | `:9094` (bypasses Windows kernel lock on :9092) |
| Host port: MySQL | `:3306` |
| Internal Kafka address | `hft-kafka-broker:29092` |
| Docker network | `hft-core-mesh` (bridge) |
| Kafka ClusterID | `MkU3OEVBNTcwNTJENDM2Qk` (KRaft, hardcoded) |

---

## 11. File Tree

```
hft-simulation-cluster/
├── portfolio_bootstrap.json        # 31-stock data blueprint (ticker, ATH, CMP, volume …)
├── docker-compose.yml              # 8-service orchestration manifest
├── Claude.md                       # This file — AI context document
├── data/
│   └── mysql_init/
│       └── ddl_init.sql            # InnoDB table schemas
├── engine-cpp-core/
│   ├── Dockerfile
│   ├── include/
│   │   └── market_structures.hpp   # Explicit char[] stack limits
│   └── src/
│       └── main.cpp                # Socket server, Kafka consumer, ANSI delta-renderer
├── gen-go-hft-scalper/
│   ├── go.mod
│   └── main.go                     # 10-goroutine pointer-driven price flash producer
├── gen-rust-darkpool/
│   ├── Cargo.toml                  # Edition 2024
│   └── src/main.rs                 # Tokio async dark-pool block trade producer
├── gen-node-macro-burst/
│   └── main.js                     # Synchronised macro shock producer (kafkajs)
├── gen-py-whale-algo/
│   └── main.py                     # Institutional whale algo raid producer
└── service-db-historian/
    └── main.py                     # Kafka consumer → bulk MySQL INSERT
```
