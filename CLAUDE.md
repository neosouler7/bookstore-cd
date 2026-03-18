# bookstore-cd — Development Guide

## Project Overview

Real-time crypto orderbook collector.
Collects orderbook snapshots from **Binance, Upbit, Bithumb, Bybit, Korbit** via WebSocket (Korbit via REST polling) and publishes each update to Redis using **SET + PUBLISH** pipeline.

Trading consumers read from Redis:
- `GET orderbook:{exchange}:{pair}` — latest snapshot
- `SUBSCRIBE orderbook:{exchange}:{pair}` — real-time stream

## Tech Stack

- **Language**: Go 1.20+
- **Transport**: gorilla/websocket (WebSocket), net/http (REST)
- **Storage**: Redis via go-redis/v9
- **Config**: YAML via gopkg.in/yaml.v3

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

### Run

```bash
# Make sure Redis is running first
redis-server

go run ./cmd/collector -config configs/config.yaml
```

## Project Structure

```
bookstore-cd/
├── cmd/collector/        # Entry point (main.go)
├── internal/
│   ├── config/           # Config loader (YAML)
│   ├── domain/           # Shared types: Orderbook, PriceLevel
│   ├── exchange/         # Exchange interface + adapters
│   │   ├── exchange.go   # Exchange interface
│   │   ├── binance/      # WebSocket depth stream
│   │   ├── upbit/        # WebSocket orderbook
│   │   ├── bithumb/      # WebSocket orderbooksnapshot
│   │   ├── bybit/        # WebSocket v5 spot
│   │   └── korbit/       # REST polling
│   └── publisher/        # Redis SET + PUBLISH
└── configs/config.yaml   # Exchange pairs, Redis addr
```

## Pair Format (Internal)

All exchange adapters use `BASE-QUOTE` format internally (e.g. `BTC-USDT`, `BTC-KRW`).
Each adapter converts to its exchange-specific format:

| Exchange | Internal | Exchange Format |
|----------|----------|----------------|
| Binance  | BTC-USDT | btcusdt        |
| Upbit    | BTC-KRW  | KRW-BTC        |
| Bithumb  | BTC-KRW  | BTC_KRW        |
| Bybit    | BTC-USDT | BTCUSDT        |
| Korbit   | BTC-KRW  | btc_krw        |

## Adding a New Exchange

1. Create `internal/exchange/{name}/ws.go` (or `rest.go`)
2. Implement the `exchange.Exchange` interface:
   - `Name() string`
   - `Connect(pairs []string) error`
   - `Stream() <-chan domain.Orderbook`
   - `Close() error`
3. Add pair conversion helpers (`toSymbol`, `fromSymbol`)
4. Register in `cmd/collector/main.go` → `buildExchanges()`
5. Add config block in `configs/config.yaml`

## Coding Conventions

- Return errors, don't panic
- Use `select { case ch <- v: default: }` (non-blocking send) to avoid blocking on slow consumers
- Goroutines started in `Connect()` must respect the `done` channel for clean shutdown
- Log with `log.Printf` — structured logging can be added later
- Keep exchange adapters independent; no cross-adapter imports

## Redis Key Convention

```
SET   orderbook:{exchange}:{pair}   <json>   # snapshot (no TTL)
PUB   orderbook:{exchange}:{pair}   <json>   # notification
```

Example keys:
- `orderbook:binance:BTC-USDT`
- `orderbook:upbit:BTC-KRW`
- `orderbook:korbit:ETH-KRW`

## Forbidden

- ❌ Blocking sends on the stream channel (use default case)
- ❌ Sharing state between exchange adapters
- ❌ Storing secrets in config.yaml (use env vars for Redis password)
