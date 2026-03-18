// Package bin implements the Exchange interface for Binance spot orderbook.
// WebSocket: wss://stream.binance.com:9443/ws/{symbol}@depth20@100ms (one connection per pair)
// REST poll: GET https://api.binance.com/api/v3/depth?symbol=BTCUSDT&limit=20 (1s, concurrent with WS)
// Rate limit: depth costs 5 weight; cap is 6000 weight/min — 1s × 2 pairs uses ~10 weight/min.
// Note: @depth20 stream carries no server timestamp; time.Now() is used instead.
package bin

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/neosouler7/bookstore-cd/internal/domain"
	"github.com/neosouler7/bookstore-cd/internal/exchange/base"
	"github.com/neosouler7/bookstore-cd/internal/exchange/xutil"
	"github.com/neosouler7/bookstore-cd/internal/notify"
)

const (
	wsBase       = "wss://stream.binance.com:9443/ws"
	restBase     = "https://api.binance.com/api/v3/depth"
	restInterval = time.Second
)

// Bin is the Binance exchange adapter.
type Bin struct {
	*base.Base
	pairs []domain.Pair
}

func New(ntf notify.Notifier) *Bin {
	return &Bin{Base: base.New(ntf)}
}

func (b *Bin) Name() string { return "bin" }

// toSymbol converts domain.Pair → "btcusdt" (WebSocket stream name, lowercase).
func toSymbol(p domain.Pair) string { return p.Symbol + p.Market }

// toUpperSymbol converts domain.Pair → "BTCUSDT" (REST parameter, uppercase).
func toUpperSymbol(p domain.Pair) string { return strings.ToUpper(p.Symbol + p.Market) }

type restResponse struct {
	Bids [][]string `json:"bids"`
	Asks [][]string `json:"asks"`
}

func (b *Bin) fetchSnapshot(p domain.Pair) (domain.Orderbook, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	url := fmt.Sprintf("%s?symbol=%s&limit=20", restBase, toUpperSymbol(p))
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
		log.Printf("bin [%s] REST parse error: %v | raw: %.200s", p.String(), err, body)
		return domain.Orderbook{}, err
	}

	return domain.Orderbook{
		Exchange:  "bin",
		Source:    "R",
		Pair:      p,
		Bids:      xutil.ParseLevels(d.Bids),
		Asks:      xutil.ParseLevels(d.Asks),
		Timestamp: time.Now().UnixMilli(),
	}, nil
}

// Connect seeds the cache then launches one REST poller and one WS loop per pair.
func (b *Bin) Connect(pairs []domain.Pair) error {
	b.pairs = pairs
	for _, p := range pairs {
		if ob, err := b.fetchSnapshot(p); err == nil {
			b.Store(ob)
		}
		pair := p
		b.StartRESTPoller(pair, restInterval, b.fetchSnapshot)
		go b.RunLoop(fmt.Sprintf("bin [%s]", pair.String()), func(isReconnect bool) error {
			return b.connectAndRead(pair, isReconnect)
		})
	}
	return nil
}

type depthMsg struct {
	Bids [][]string `json:"bids"`
	Asks [][]string `json:"asks"`
}

// connectAndRead opens a WebSocket and reads until an error or done is closed.
func (b *Bin) connectAndRead(p domain.Pair, isReconnect bool) error {
	url := fmt.Sprintf("%s/%s@depth20@100ms", wsBase, toSymbol(p))
	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	b.NotifyReconnected(fmt.Sprintf("bin [%s]", p.String()), isReconnect)

	for {
		select {
		case <-b.Done():
			return nil
		default:
		}

		conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}

		var d depthMsg
		if err := json.Unmarshal(msg, &d); err != nil {
			log.Printf("bin [%s] WS parse error: %v | raw: %.200s", p.String(), err, msg)
			continue
		}

		b.Store(domain.Orderbook{
			Exchange:  "bin",
			Source:    "W",
			Pair:      p,
			Bids:      xutil.ParseLevels(d.Bids),
			Asks:      xutil.ParseLevels(d.Asks),
			Timestamp: time.Now().UnixMilli(),
		})
	}
}
