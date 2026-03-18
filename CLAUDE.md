# bookstore-cd — Development Guide

## Project Overview

Real-time crypto orderbook collector.
Collects orderbook snapshots from **Binance, Upbit, Bithumb, Bybit, Korbit** via WebSocket + concurrent REST polling,
and publishes each update to Redis using **SET + PUBLISH** pipeline.

Trading consumers read from Redis:
- `GET orderbook:{exchange}:{market}:{symbol}` — latest snapshot
- `SUBSCRIBE orderbook:{exchange}:{market}:{symbol}` — real-time stream

## Tech Stack

- **Language**: Go 1.20+
- **Transport**: gorilla/websocket (WebSocket), net/http (REST poll)
- **Storage**: Redis via go-redis/v9
- **Config**: YAML via gopkg.in/yaml.v3
- **Alerts**: Telegram via golang.org/x/time (token-bucket rate limiter)
- **Deploy**: Docker / docker-compose or systemd

## Development Workflow

### Build

```bash
go build ./...
go build -o bin/collector ./cmd/collector
```

### Test

```bash
go test ./...
go test -v -race ./...
go test -run TestName ./internal/...
```

### Lint & Format

```bash
go vet ./...
gofmt -l .          # list files that need formatting
gofmt -w .          # fix formatting
```

### Run (local)

```bash
# Redis must be running, addr must be localhost:6379 in config
redis-server

go run ./cmd/collector -config configs/config.yaml
```

### Run (Docker)

```bash
docker compose up -d          # build image + start Redis + collector
docker compose logs -f        # follow logs
docker compose down           # stop all
```

> When using Docker, `configs/config.yaml` must have `redis.addr: "redis:6379"`.
> When running locally, use `redis.addr: "localhost:6379"`.

## Project Structure

```
bookstore-cd/
├── cmd/collector/        # Entry point (main.go) — wiring, fan-in, stats, watchdog
├── deployments/          # systemd service unit (alternative to Docker)
├── Dockerfile            # Multi-stage build: Go builder → Alpine runtime
├── docker-compose.yml    # Redis + collector services
├── internal/
│   ├── config/           # Config loader (YAML) — ExchangeConfig, PairTarget, TelegramConfig
│   ├── domain/           # Shared types: Orderbook, Pair, PriceLevel
│   ├── exchange/
│   │   ├── exchange.go   # Exchange interface
│   │   ├── base/         # Shared Base struct embedded by all adapters
│   │   ├── xutil/        # Shared helpers (ParseLevels)
│   │   ├── bin/          # Binance  — WS depth stream + REST poll (1 conn per pair)
│   │   ├── upb/          # Upbit    — WS orderbook + REST poll/5s (1 conn all pairs); REST rate limit: 10 req/s → 5s interval to avoid 429
│   │   ├── bmb/          # Bithumb  — WS orderbooksnapshot + REST poll (1 conn all pairs); WS content: {symbol,datetime(µs str),asks,bids}; REST: /public/orderbook/{SYM}?count=50
│   │   ├── byb/          # Bybit    — WS v5 spot + REST poll + ping/20s (1 conn all pairs); snapshot-only (deltas discarded); REST result has ts(ms)
│   │   └── kbt/          # Korbit   — WS v2 public + REST poll (1 conn all pairs)
│   ├── notify/           # Telegram notifier — rate-limited (20/min), multi-chat
│   ├── pricer/           # Effective price calculator (CalcBuyPrice / CalcSellPrice)
│   └── publisher/        # Redis SET + PUBLISH pipeline
└── configs/config.yaml   # Exchange markets + targets, Redis, Telegram
```

## Pair Format (Internal)

All pairs are stored **lowercase** using `:` as separator, in `{market}:{symbol}` order.

| Code | Name()  | Internal pair | Exchange format |
|------|---------|---------------|-----------------|
| bin  | "bin"   | usdt:btc      | btcusdt (WS) / BTCUSDT (REST) |
| upb  | "upb"   | krw:btc       | KRW-BTC         |
| bmb  | "bmb"   | krw:btc       | BTC_KRW         |
| byb  | "byb"   | usdt:btc      | BTCUSDT         |
| kbt  | "kbt"   | krw:btc       | btc_krw         |

## Config Structure

```yaml
redis:
  addr: "redis:6379"      # use localhost:6379 for local dev
  password: ""
  db: 0

telegram:
  token: "BOT_TOKEN"
  chat_id: [123456789]    # list of chat IDs — all receive every alert
  enabled: true

exchanges:
  bin:
    enabled: true
    markets:
      USDT:
        BTC: { buy: 10000, sell: 10000 }  # both in quote (USDT) units
        ETH: { buy: 10000, sell: 10000 }
```

`buy` and `sell` targets are both denominated in the **market (quote) currency**.
- `buy: 10000` — walk asks accumulating quote cost; return the price of the last level touched when cumulative cost ≥ target
- `sell: 10000` — walk bids accumulating quote value; return the price of the last level touched when cumulative value ≥ target

## Adding a New Exchange

1. Create `internal/exchange/{code}/adapter.go`
2. Embed `*base.Base` and implement remaining interface methods:
   - `Name() string`
   - `Connect(pairs []domain.Pair) error`
3. Add pair conversion helpers (`toSymbol`, `fromSymbol`)
4. In `Connect`: call `b.StartRESTPoller()` per pair, then `go b.RunLoop(name, b.connectAndRead)`
5. In `connectAndRead(isReconnect bool)`: call `b.NotifyReconnected()`, `b.Done()`, `b.Store()`
6. Register in `cmd/collector/main.go` → `buildExchanges()` builders table
7. Add config block in `configs/config.yaml` under `exchanges:`

## base.Base Embedding Pattern

All adapters embed `*base.Base` which provides:
- `Store(ob)` — write to cache + forward to stream (non-blocking)
- `Latest(pair)` — read from cache
- `Stream()` — read-only orderbook channel
- `Done()` — shutdown signal channel
- `Close()` — closes the done channel
- `RunLoop(name, connectFn)` — reconnect loop with 5s delay + Telegram alert on loss
- `NotifyReconnected(name, isReconnect)` — Telegram alert on successful reconnect
- `StartRESTPoller(pair, interval, fetchFn)` — concurrent REST polling goroutine

## Coding Conventions

- Return errors, don't panic
- Use `select { case ch <- v: default: }` (non-blocking send) to avoid blocking on slow consumers
- Goroutines started in `Connect()` must respect the `done` channel for clean shutdown
- On WebSocket error: RunLoop waits 5s and reconnects; REST poller continues independently
- Log with `log.Printf` — structured logging can be added later
- Keep exchange adapters independent; no cross-adapter imports

## Redis Key Convention

```
SET   orderbook-json:{exchange}:{market}:{symbol}   <json>              # full snapshot (no TTL)
SET   orderbook:{exchange}:{market}:{symbol}        {ask}:{bid}:{ts}    # compact calculated prices
PUB   orderbook:{exchange}:{market}:{symbol}        {ask}:{bid}:{ts}    # real-time notification
```

- `ask` / `bid` are the average execution prices calculated by the pricer using configured targets
- `ts` is the exchange timestamp in unix milliseconds
- If no target is configured for a pair, ask/bid are `0.00`

Examples:
- `orderbook-json:bin:usdt:btc` → full JSON payload
- `orderbook:bin:usdt:btc`      → `"95234.12:95230.45:1710000000000"`
- `orderbook:upb:krw:btc`
- `orderbook:kbt:krw:eth`

## Forbidden

- ❌ Blocking sends on the stream channel (use default case)
- ❌ Sharing state between exchange adapters
- ❌ Storing secrets in config.yaml (use env vars for Redis password / Telegram token)
