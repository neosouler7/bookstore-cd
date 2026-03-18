// Package publisher writes normalized orderbook snapshots to Redis.
// For each update it atomically writes three operations in one pipeline:
//   1. SET  orderbook-json:{exchange}:{pair}  <json>               (full snapshot, includes source field)
//   2. SET  orderbook:{exchange}:{pair}       {source}:{ask}:{bid}:{ts} (compact prices)
//   3. PUBLISH orderbook:{exchange}:{pair}    {source}:{ask}:{bid}:{ts} (real-time notification)
//
// Trading consumers can:
//   - GET orderbook-json:... for the full orderbook at startup
//   - GET orderbook:...      for the latest calculated ask/bid prices (e.g. "W:95234.12:95230.45:1710000000000")
//   - SUBSCRIBE orderbook:...  to get notified on every update
package publisher

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/neosouler7/bookstore-cd/internal/domain"
	"github.com/redis/go-redis/v9"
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

// Publish stores the full orderbook snapshot and the compact price string, then notifies subscribers.
//
//	orderbook-json:{exchange}:{pair}  → full JSON payload
//	orderbook:{exchange}:{pair}       → "{askAvgPrice}:{bidAvgPrice}:{timestamp}"
//
// compact must be formatted as "{askAvgPrice}:{bidAvgPrice}:{timestamp}" by the caller.
func (r *Redis) Publish(ctx context.Context, ob domain.Orderbook, compact string) error {
	data, err := json.Marshal(ob)
	if err != nil {
		return fmt.Errorf("publisher: marshal: %w", err)
	}

	base := fmt.Sprintf("%s:%s", ob.Exchange, ob.Pair)
	jsonKey := "orderbook-json:" + base
	compactKey := "orderbook:" + base

	pipe := r.client.Pipeline()
	pipe.Set(ctx, jsonKey, data, 0)
	pipe.Set(ctx, compactKey, compact, 0)
	pipe.Publish(ctx, compactKey, compact)
	_, err = pipe.Exec(ctx)
	return err
}

// Close releases the Redis connection.
func (r *Redis) Close() error {
	return r.client.Close()
}
