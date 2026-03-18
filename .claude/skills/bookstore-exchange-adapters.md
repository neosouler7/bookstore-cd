---
name: bookstore-exchange-adapters
description: How to implement, modify, or debug exchange adapters. Use when working on any file inside internal/exchange/.
---

# Exchange Adapters

## Interface

```go
type Exchange interface {
    Name() string
    Connect(pairs []string) error  // pairs in "BASE-QUOTE" format
    Stream() <-chan domain.Orderbook
    Close() error
}
```

## Pair Format Conversion

Every adapter must convert between internal `BASE-QUOTE` and its exchange-specific format:

```go
// Binance: "BTC-USDT" → "btcusdt"
strings.ToLower(strings.ReplaceAll(pair, "-", ""))

// Upbit: "BTC-KRW" → "KRW-BTC"  (base/quote swapped!)
parts := strings.SplitN(pair, "-", 2)
return parts[1] + "-" + parts[0]

// Bithumb: "BTC-KRW" → "BTC_KRW"
strings.ReplaceAll(pair, "-", "_")

// Bybit: "BTC-USDT" → "BTCUSDT"
strings.ReplaceAll(pair, "-", "")

// Korbit: "BTC-KRW" → "btc_krw"
strings.ToLower(strings.ReplaceAll(pair, "-", "_"))
```

## WebSocket Pattern (Binance/Upbit/Bithumb/Bybit)

```go
type MyExchange struct {
    conn   *websocket.Conn
    stream chan domain.Orderbook
    done   chan struct{}
}

func (e *MyExchange) Connect(pairs []string) error {
    conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
    // subscribe...
    go e.readLoop()
    return nil
}

func (e *MyExchange) readLoop() {
    defer e.conn.Close()
    for {
        select {
        case <-e.done:
            return
        default:
        }
        e.conn.SetReadDeadline(time.Now().Add(30 * time.Second))
        _, msg, err := e.conn.ReadMessage()
        // parse → domain.Orderbook
        select {
        case e.stream <- ob:
        default: // drop if consumer slow
        }
    }
}
```

## REST Polling Pattern (Korbit)

```go
func (k *Korbit) pollLoop(pair string) {
    ticker := time.NewTicker(k.pollInterval)
    defer ticker.Stop()
    for {
        select {
        case <-k.done:
            return
        case <-ticker.C:
            ob, err := k.fetch(pair)
            // non-blocking send
        }
    }
}
```

## Bybit Ping

Bybit requires a ping every 20 seconds or the server closes the connection:

```go
go func() {
    ticker := time.NewTicker(20 * time.Second)
    for range ticker.C {
        conn.WriteJSON(map[string]string{"op": "ping"})
    }
}()
```

## Common Mistakes

- ❌ Blocking send `e.stream <- ob` without select → deadlock if consumer stops
- ❌ Not setting `ReadDeadline` → goroutine leaks on silent disconnect
- ❌ Forgetting to swap base/quote for Upbit (`KRW-BTC` not `BTC-KRW`)
