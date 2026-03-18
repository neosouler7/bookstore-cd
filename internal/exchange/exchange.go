package exchange

import "github.com/neosouler7/bookstore-cd/internal/domain"

// Exchange is the common interface every exchange adapter must implement.
type Exchange interface {
	// Name returns the exchange identifier (e.g. "binance", "upbit").
	Name() string

	// Connect opens the connection and starts streaming orderbook updates
	// for the given pairs (internal format: "BASE-QUOTE").
	Connect(pairs []string) error

	// Stream returns a read-only channel of normalized orderbook snapshots.
	Stream() <-chan domain.Orderbook

	// Close gracefully shuts down the connection.
	Close() error
}
