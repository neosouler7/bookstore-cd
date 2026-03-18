// Package base provides the shared struct and methods embedded by every exchange adapter.
// Each adapter embeds *Base to avoid repeating store/Latest/Stream/Close/RunLoop/StartRESTPoller.
package base

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/neosouler7/bookstore-cd/internal/domain"
	"github.com/neosouler7/bookstore-cd/internal/notify"
)

// Base holds common state and behaviour shared by all exchange adapters.
type Base struct {
	mu       sync.RWMutex
	latest   map[string]domain.Orderbook
	stream   chan domain.Orderbook
	done     chan struct{}
	Notifier notify.Notifier
}

// New initialises a Base ready for use.
func New(ntf notify.Notifier) *Base {
	return &Base{
		latest:   make(map[string]domain.Orderbook),
		stream:   make(chan domain.Orderbook, 256),
		done:     make(chan struct{}),
		Notifier: ntf,
	}
}

// Store saves ob to the in-memory cache and forwards it to the stream (non-blocking).
func (b *Base) Store(ob domain.Orderbook) {
	b.mu.Lock()
	b.latest[ob.Pair.String()] = ob
	b.mu.Unlock()
	select {
	case b.stream <- ob:
	default:
	}
}

// Latest returns the most recent cached orderbook for the given pair.
func (b *Base) Latest(pair domain.Pair) (domain.Orderbook, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	ob, ok := b.latest[pair.String()]
	return ob, ok
}

// Stream returns the read-only channel of orderbook snapshots.
func (b *Base) Stream() <-chan domain.Orderbook { return b.stream }

// Done exposes the done channel for use inside adapter goroutines.
func (b *Base) Done() <-chan struct{} { return b.done }

// Close signals all goroutines to stop.
func (b *Base) Close() error {
	close(b.done)
	return nil
}

// RunLoop runs connect in a retry loop, restarting after 5s on any error.
// Sends Telegram alerts on connection loss and on successful reconnect.
// connect(isReconnect bool) must return nil only when done is closed (clean shutdown).
func (b *Base) RunLoop(name string, connect func(bool) error) {
	reconnecting := false
	for {
		select {
		case <-b.done:
			return
		default:
		}

		if err := connect(reconnecting); err != nil {
			msg := fmt.Sprintf("[bookstore-cd] %s: ws lost, reconnecting in 5s", name)
			log.Println(msg)
			_ = b.Notifier.Send(context.Background(), msg)
			reconnecting = true
			time.Sleep(5 * time.Second)
		} else {
			return // clean shutdown
		}
	}
}

// NotifyReconnected sends a Telegram "reconnected" alert when isReconnect is true.
// Call this inside connectAndRead immediately after a successful Dial.
func (b *Base) NotifyReconnected(name string, isReconnect bool) {
	if !isReconnect {
		return
	}
	msg := fmt.Sprintf("[bookstore-cd] %s: ws reconnected", name)
	log.Println(msg)
	_ = b.Notifier.Send(context.Background(), msg)
}

// StartRESTPoller launches a goroutine that calls fetch every interval and stores the result.
// Errors from fetch are silently dropped — REST is a best-effort supplement to WS.
func (b *Base) StartRESTPoller(p domain.Pair, interval time.Duration, fetch func(domain.Pair) (domain.Orderbook, error)) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-b.done:
				return
			case <-ticker.C:
				if ob, err := fetch(p); err == nil {
					b.Store(ob)
				}
			}
		}
	}()
}
