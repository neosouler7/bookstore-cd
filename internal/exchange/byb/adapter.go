// Package byb implements the Exchange interface for Bybit spot orderbook.
// WebSocket: wss://stream.bybit.com/v5/public/spot (one connection for all pairs)
// REST poll: GET https://api.bybit.com/v5/market/orderbook?category=spot&symbol=BTCUSDT (1s, concurrent with WS)
// Rate limit: 600 req per 5s window — 1s interval with 2 pairs uses 2 req/s, well within limit.
// Server timestamp: WS message carries "ts" (unix ms); REST uses time.Now() as fallback.
// Bybit requires a ping every 20s to keep the connection alive.
package byb

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/neosouler7/bookstore-cd/internal/domain"
	"github.com/neosouler7/bookstore-cd/internal/exchange/base"
	"github.com/neosouler7/bookstore-cd/internal/exchange/xutil"
	"github.com/neosouler7/bookstore-cd/internal/notify"
)

const (
	wsURL        = "wss://stream.bybit.com/v5/public/spot"
	restURL      = "https://api.bybit.com/v5/market/orderbook"
	restInterval = time.Second
)

// Byb is the Bybit exchange adapter.
type Byb struct {
	*base.Base
	pairs     []domain.Pair
	symMu     sync.RWMutex
	symToPair map[string]domain.Pair // guarded by symMu
}

func New(ntf notify.Notifier) *Byb {
	return &Byb{
		Base:      base.New(ntf),
		symToPair: make(map[string]domain.Pair),
	}
}

func (b *Byb) Name() string { return "byb" }

// toSymbol converts domain.Pair{Symbol:"btc", Market:"usdt"} → "BTCUSDT" (Bybit format).
func toSymbol(p domain.Pair) string { return strings.ToUpper(p.Symbol + p.Market) }

type restResult struct {
	Symbol string     `json:"s"`
	Bids   [][]string `json:"b"`
	Asks   [][]string `json:"a"`
	Ts     int64      `json:"ts"` // unix ms from exchange
}

type restResponse struct {
	Result restResult `json:"result"`
}

func (b *Byb) fetchSnapshot(p domain.Pair) (domain.Orderbook, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	url := fmt.Sprintf("%s?category=spot&symbol=%s&limit=50", restURL, toSymbol(p))
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return domain.Orderbook{}, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return domain.Orderbook{}, err
	}

	var d restResponse
	if err := json.Unmarshal(body, &d); err != nil {
		log.Printf("byb [%s] REST parse error: %v | raw: %.200s", p.String(), err, body)
		return domain.Orderbook{}, err
	}

	ts := d.Result.Ts
	if ts == 0 {
		ts = time.Now().UnixMilli()
	}

	return domain.Orderbook{
		Exchange:  "byb",
		Source:    "R",
		Pair:      p,
		Bids:      xutil.ParseLevels(d.Result.Bids),
		Asks:      xutil.ParseLevels(d.Result.Asks),
		Timestamp: ts,
	}, nil
}

// Connect seeds the cache then launches one REST poller per pair and the shared WS loop.
// symToPair is fully populated before any goroutine starts.
func (b *Byb) Connect(pairs []domain.Pair) error {
	b.pairs = pairs
	b.symMu.Lock()
	for _, p := range pairs {
		b.symToPair[toSymbol(p)] = p
	}
	b.symMu.Unlock()

	for _, p := range pairs {
		if ob, err := b.fetchSnapshot(p); err == nil {
			b.Store(ob)
		}
		b.StartRESTPoller(p, restInterval, b.fetchSnapshot)
	}
	go b.RunLoop("byb", b.connectAndRead)
	return nil
}

type orderbookData struct {
	Symbol string     `json:"s"`
	Bids   [][]string `json:"b"`
	Asks   [][]string `json:"a"`
}

type wsMsg struct {
	Topic string        `json:"topic"`
	Type  string        `json:"type"` // "snapshot" or "delta"
	Ts    int64         `json:"ts"`   // unix ms from exchange
	Data  orderbookData `json:"data"`
}

// connectAndRead opens a WebSocket and reads until an error or done is closed.
// A ping goroutine sends {"op":"ping"} every 20s while the connection is open.
func (b *Byb) connectAndRead(isReconnect bool) error {
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	b.NotifyReconnected("byb", isReconnect)

	args := make([]string, 0, len(b.pairs))
	for _, p := range b.pairs {
		args = append(args, "orderbook.50."+toSymbol(p))
	}
	sub := map[string]interface{}{"op": "subscribe", "args": args}
	if err := conn.WriteJSON(sub); err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}

	// Ping goroutine exits when connectAndRead returns (pingDone is closed).
	pingDone := make(chan struct{})
	defer close(pingDone)
	go func() {
		ticker := time.NewTicker(20 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-pingDone:
				return
			case <-b.Done():
				return
			case <-ticker.C:
				if err := conn.WriteJSON(map[string]string{"op": "ping"}); err != nil {
					log.Printf("byb ping: %v", err)
					return
				}
			}
		}
	}()

	for {
		select {
		case <-b.Done():
			return nil
		default:
		}

		conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}

		var d wsMsg
		if err := json.Unmarshal(raw, &d); err != nil || d.Topic == "" || d.Type != "snapshot" {
			if err != nil {
				log.Printf("byb WS parse error: %v | raw: %.200s", err, raw)
			}
			continue
		}

		b.symMu.RLock()
		pair, ok := b.symToPair[d.Data.Symbol]
		b.symMu.RUnlock()
		if !ok {
			continue
		}

		b.Store(domain.Orderbook{
			Exchange:  "byb",
			Source:    "W",
			Pair:      pair,
			Bids:      xutil.ParseLevels(d.Data.Bids),
			Asks:      xutil.ParseLevels(d.Data.Asks),
			Timestamp: d.Ts,
		})
	}
}
