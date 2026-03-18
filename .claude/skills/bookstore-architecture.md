---
name: bookstore-architecture
description: Overall architecture, data flow, and design decisions for bookstore-cd. Use when adding features, refactoring, or understanding how components connect.
---

# bookstore-cd Architecture

## Data Flow

```
Exchange WebSocket/REST
        │
        ▼
  Exchange Adapter         (internal/exchange/{name}/)
  [Connect → readLoop]
        │  chan domain.Orderbook
        ▼
  Fan-In (main.go)         merged channel
        │
        ▼
  Redis Publisher          (internal/publisher/redis.go)
  [SET + PUBLISH pipeline]
        │
        ▼
     Redis
  ┌────────────────────────────┐
  │ key: orderbook:ex:pair     │  ← latest snapshot (GET)
  │ channel: orderbook:ex:pair │  ← real-time stream (SUBSCRIBE)
  └────────────────────────────┘
        │
        ▼
  Trading Consumer (separate program)
```

## Package Responsibilities

| Package | Responsibility |
|---------|---------------|
| `internal/domain` | Shared value types only (`Orderbook`, `PriceLevel`). No business logic. |
| `internal/exchange` | `Exchange` interface definition. No implementations here. |
| `internal/exchange/{name}` | Isolated adapter per exchange. Only knows about `domain` types. |
| `internal/publisher` | Redis I/O. Knows nothing about exchanges. |
| `internal/config` | YAML deserialization only. |
| `cmd/collector` | Wires everything together. Contains `buildExchanges` and `fanIn`. |

## Key Design Decisions

1. **Non-blocking channel sends**: All adapters use `select { case ch <- ob: default: }` so a slow publisher never blocks the WebSocket read loop.
2. **One connection per pair (Binance/Bybit)** vs **one connection for all pairs (Upbit/Bithumb)**: Binance/Bybit stream per-symbol URLs; Upbit/Bithumb accept a list at subscription time.
3. **Korbit REST polling**: Korbit has no public WebSocket. `korbit.New(interval)` spawns one goroutine per pair.
4. **Pipeline SET+PUBLISH**: Atomic in a single Redis round-trip, minimising latency.
5. **No reconnection logic yet**: On read error, adapters log and return. `main.go` should add a restart loop.

## Adding a New Exchange

See `.claude/commands/add-exchange.md`.
