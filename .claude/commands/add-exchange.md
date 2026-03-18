# Add Exchange

Scaffold a new exchange adapter.

## Steps

1. Ask the user for: exchange name, WebSocket URL (or REST endpoint), pair format, message structure.
2. Create `internal/exchange/{name}/ws.go` (or `rest.go` for REST-polling).
3. Implement the `exchange.Exchange` interface:
   - `Name() string`
   - `Connect(pairs []string) error`
   - `Stream() <-chan domain.Orderbook`
   - `Close() error`
4. Add pair-format conversion helpers (`toSymbol`, `fromSymbol`).
5. Register the adapter in `cmd/collector/main.go` → `buildExchanges()`.
6. Add a config block in `configs/config.yaml`.
7. Run `go build ./...` to verify no compilation errors.
