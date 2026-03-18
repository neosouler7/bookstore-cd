package exchange

import "github.com/neosouler7/bookstore-cd/internal/domain"

// Exchange is the common interface every exchange adapter must implement.
type Exchange interface {
	// Name returns the short exchange identifier (e.g. "bin", "upb").
	Name() string

	// Connect opens the connection and starts streaming orderbook updates.
	Connect(pairs []domain.Pair) error

	// Stream returns a read-only channel of normalized orderbook snapshots.
	Stream() <-chan domain.Orderbook

	// Latest returns the most recent cached orderbook for the given pair.
	Latest(pair domain.Pair) (domain.Orderbook, bool)

	// Close gracefully shuts down the connection.
	Close() error
}
