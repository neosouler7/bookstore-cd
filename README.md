# bookstore-cd

Real-time crypto orderbook collector. Connects to **Binance, Upbit, Bithumb, Bybit, and Korbit** via WebSocket with concurrent REST polling, and publishes every orderbook snapshot to Redis for downstream trading consumers.

## Features

- **Hybrid WebSocket + REST** — WebSocket delivers real-time updates; REST polls every 1s to fill reconnection gaps
- **Per-exchange isolation** — if one exchange drops, only that adapter reconnects (5s delay); others are unaffected
- **Effective price calculator** — walks orderbook levels to compute the average execution price for a configured target amount
- **Telegram alerts** — notifies on start, stop, WebSocket loss/reconnect, and stale data; rate-limited to 20 msg/min
- **Stats logger** — logs count/avg/last latency per exchange+pair every 10s
- **Docker ready** — single `docker compose up` starts Redis + collector

## Exchanges

| Code | Exchange | Market  | WebSocket |
|------|----------|---------|-----------|
| bin  | Binance  | USDT    | `wss://stream.binance.com:9443/ws` |
| upb  | Upbit    | KRW     | `wss://api.upbit.com/websocket/v1` — REST polls every 5s (429 suppressed; WS covers gaps) |
| bmb  | Bithumb  | KRW     | `wss://pubwss.bithumb.com/pub/ws` — WS: `{symbol, datetime(µs str), asks, bids}`; REST: `/public/orderbook/{SYM}?count=50` |
| byb  | Bybit    | USDT    | `wss://stream.bybit.com/v5/public/spot` — snapshot-only (deltas discarded); REST result carries `ts` (ms) |
| kbt  | Korbit   | KRW     | `wss://ws-api.korbit.co.kr/v2/public` |

## Quick Start

### Docker (recommended)

```bash
# 1. Edit configs/config.yaml — set telegram token/chat_id, adjust targets
# 2. Make sure redis.addr is "redis:6379"
docker compose up -d
docker compose logs -f
```

### Local

```bash
# 1. Edit configs/config.yaml — set redis.addr to "localhost:6379"
redis-server &
go run ./cmd/collector -config configs/config.yaml
```

## Configuration

`configs/config.yaml`:

```yaml
redis:
  addr: "redis:6379"       # "localhost:6379" for local dev
  password: ""
  db: 0

telegram:
  token: "YOUR_BOT_TOKEN"
  chat_id: [123456789]     # list — all IDs receive every alert
  enabled: true

exchanges:
  bin:
    enabled: true
    markets:
      USDT:
        BTC: { buy: 10000, sell: 10000 }   # quote (USDT) amount
        ETH: { buy: 10000, sell: 10000 }
  upb:
    enabled: true
    markets:
      KRW:
        BTC: { buy: 10000000, sell: 10000000 }   # quote (KRW) amount
        ETH: { buy: 10000000, sell: 10000000 }
  # bmb, byb, kbt follow the same pattern
```

**`buy` / `sell`** are both denominated in the **market (quote) currency** (USDT or KRW):
- `buy: 10000` — walk asks accumulating quote cost; the ask price in Redis is the last level touched when cumulative cost ≥ 10,000
- `sell: 10000` — walk bids accumulating quote value; the bid price in Redis is the last level touched when cumulative value ≥ 10,000

## Redis Schema

Every orderbook update writes three operations in one pipeline:

| Key | Value | Use |
|-----|-------|-----|
| `orderbook-json:{exchange}:{market}:{symbol}` | full JSON | snapshot at startup |
| `orderbook:{exchange}:{market}:{symbol}` | `{askAvg}:{bidAvg}:{timestamp}` | lightweight price polling |
| PUBLISH `orderbook:{exchange}:{market}:{symbol}` | `{askAvg}:{bidAvg}:{timestamp}` | real-time stream |

`askAvg` and `bidAvg` are the average execution prices calculated from configured `buy`/`sell` targets.

```bash
redis-cli get       "orderbook-json:bin:usdt:btc"   # full JSON snapshot
redis-cli get       "orderbook:bin:usdt:btc"         # "95234.12:95230.45:1710000000000"
redis-cli subscribe "orderbook:upb:krw:btc"          # live compact updates
redis-cli keys      "orderbook:*"                    # all tracked keys
```

Full JSON payload (`orderbook-json:...`):
```json
{
  "exchange": "bin",
  "pair": "usdt:btc",
  "bids": [["95200.00", "0.5"], ...],
  "asks": [["95201.00", "0.3"], ...],
  "timestamp": 1710000000000
}
```

## Log Output

```
bin connected (2 pairs)
upb connected (2 pairs)
...
collector running – press Ctrl+C to stop

[stats] bin:usdt:btc      count=847  avg=4ms   last=3ms   ask=95234.12      bid=95230.45      ts=1710000000000
[stats] upb:krw:btc       count=312  avg=11ms  last=9ms   ask=131500000.00  bid=131490000.00  ts=1710000000000
```

## Project Structure

```
bookstore-cd/
├── cmd/collector/        # main.go — wiring, publish loop, stats, watchdog
├── deployments/          # systemd service unit (alternative to Docker)
├── Dockerfile
├── docker-compose.yml
├── internal/
│   ├── config/           # YAML config loader
│   ├── domain/           # Orderbook, Pair, PriceLevel types
│   ├── exchange/
│   │   ├── base/         # Shared Base struct (embedded by all adapters)
│   │   ├── xutil/        # ParseLevels helper
│   │   ├── bin/          # Binance adapter
│   │   ├── upb/          # Upbit adapter
│   │   ├── bmb/          # Bithumb adapter
│   │   ├── byb/          # Bybit adapter
│   │   └── kbt/          # Korbit adapter
│   ├── notify/           # Telegram notifier (rate-limited, multi-chat)
│   ├── pricer/           # Effective price calculator
│   └── publisher/        # Redis SET + PUBLISH
└── configs/config.yaml
```

## Deployment (systemd)

As an alternative to Docker, copy the binary to a Linux server:

```bash
go build -o bin/collector ./cmd/collector
scp bin/collector user@server:/opt/bookstore-cd/bin/
scp configs/config.yaml user@server:/opt/bookstore-cd/configs/
scp deployments/bookstore-cd.service user@server:/etc/systemd/system/

systemctl enable bookstore-cd
systemctl start bookstore-cd
journalctl -u bookstore-cd -f
```
