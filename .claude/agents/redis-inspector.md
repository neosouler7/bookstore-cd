---
name: redis-inspector
description: Inspects live Redis data for orderbook keys. Use to verify the collector is publishing correctly.
---

# Redis Inspector

Check that the collector is publishing data correctly:

```bash
# List all orderbook keys
redis-cli keys "orderbook:*"

# Sample one key per exchange
redis-cli get "orderbook:binance:BTC-USDT"
redis-cli get "orderbook:upbit:BTC-KRW"
redis-cli get "orderbook:bithumb:BTC-KRW"
redis-cli get "orderbook:bybit:BTC-USDT"
redis-cli get "orderbook:korbit:BTC-KRW"
```

Parse each JSON value and report:
- Number of bid/ask levels
- Timestamp freshness (how many ms ago)
- Any missing exchanges
- Any malformed data
