---
name: bookstore-redis
description: Redis integration details: key schema, publish/subscribe pattern, consumer examples. Use when working on publisher or building a trading consumer.
---

# Redis Integration

## Publisher (`internal/publisher/redis.go`)

```go
key := fmt.Sprintf("orderbook:%s:%s", ob.Exchange, ob.Pair)

pipe := r.client.Pipeline()
pipe.Set(ctx, key, jsonData, 0)     // snapshot, no TTL
pipe.Publish(ctx, key, jsonData)    // real-time notification
pipe.Exec(ctx)
```

## Key Schema

```
orderbook:{exchange}:{pair}

Examples:
  orderbook:binance:BTC-USDT
  orderbook:upbit:BTC-KRW
  orderbook:bithumb:BTC-KRW
  orderbook:bybit:BTC-USDT
  orderbook:korbit:ETH-KRW
```

## Consuming from Redis (Trading Program)

### Go Consumer Example

```go
import "github.com/redis/go-redis/v9"

rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})

// 1. Load latest snapshot at startup
val, _ := rdb.Get(ctx, "orderbook:binance:BTC-USDT").Bytes()
var ob domain.Orderbook
json.Unmarshal(val, &ob)

// 2. Subscribe for real-time updates
pubsub := rdb.Subscribe(ctx, "orderbook:binance:BTC-USDT")
for msg := range pubsub.Channel() {
    var ob domain.Orderbook
    json.Unmarshal([]byte(msg.Payload), &ob)
    // act on ob...
}
```

### Subscribe to All Pairs of an Exchange

```go
pubsub := rdb.PSubscribe(ctx, "orderbook:binance:*")
```

### Subscribe to Same Pair Across All Exchanges

```go
pubsub := rdb.PSubscribe(ctx, "orderbook:*:BTC-KRW")
```

## Data Format (domain.Orderbook JSON)

```json
{
  "exchange": "binance",
  "pair": "BTC-USDT",
  "bids": [
    {"price": "83500.00", "amount": "0.15"},
    {"price": "83499.50", "amount": "0.32"}
  ],
  "asks": [
    {"price": "83501.00", "amount": "0.10"},
    {"price": "83502.00", "amount": "0.45"}
  ],
  "timestamp": 1710741600000
}
```

## Verifying Data

```bash
redis-cli keys "orderbook:*"
redis-cli get "orderbook:binance:BTC-USDT" | jq .
redis-cli subscribe "orderbook:upbit:BTC-KRW"
```
