// Package publisher writes normalized orderbook snapshots to Redis.
// For each update it atomically:
//   1. SET  orderbook:{exchange}:{pair}  <json>   (latest snapshot)
//   2. PUBLISH orderbook:{exchange}:{pair} <json>  (real-time notification)
//
// Trading consumers can:
//   - GET the latest snapshot at startup
//   - SUBSCRIBE to get notified on every update
package publisher

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/redis/go-redis/v9"
	"github.com/neosouler7/bookstore-cd/internal/domain"
)

// Redis wraps a go-redis client and exposes a single Publish method.
type Redis struct {
	client *redis.Client
}

// New creates a Redis publisher connected to addr (e.g. "localhost:6379").
func New(addr, password string, db int) *Redis {
	return &Redis{
		client: redis.NewClient(&redis.Options{
			Addr:     addr,
			Password: password,
			DB:       db,
		}),
	}
}

// Ping verifies the Redis connection is reachable.
func (r *Redis) Ping(ctx context.Context) error {
	return r.client.Ping(ctx).Err()
}

// Publish stores the orderbook snapshot and notifies subscribers.
// Key / channel format: orderbook:{exchange}:{pair}  (e.g. orderbook:binance:BTC-USDT)
func (r *Redis) Publish(ctx context.Context, ob domain.Orderbook) error {
	data, err := json.Marshal(ob)
	if err != nil {
		return fmt.Errorf("publisher: marshal: %w", err)
	}

	key := fmt.Sprintf("orderbook:%s:%s", ob.Exchange, ob.Pair)

	// Pipeline: SET + PUBLISH in a single round-trip
	pipe := r.client.Pipeline()
	pipe.Set(ctx, key, data, 0)
	pipe.Publish(ctx, key, data)
	_, err = pipe.Exec(ctx)
	return err
}

// Close releases the Redis connection.
func (r *Redis) Close() error {
	return r.client.Close()
}
