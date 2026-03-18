// Package upb implements the Exchange interface for Upbit spot orderbook.
// WebSocket: wss://api.upbit.com/websocket/v1 (one connection for all pairs)
// REST poll: GET https://api.upbit.com/v1/orderbook?markets=KRW-BTC (1s, concurrent with WS)
// Rate limit: 10 req/s — 1s × 2 pairs uses 2 req/s, safely within limit.
// Server timestamp: exchange provides ms timestamp in both WS and REST responses.
package upb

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
	"github.com/neosouler7/bookstore-cd/internal/notify"
)

const (
	wsURL        = "wss://api.upbit.com/websocket/v1"
	restURL      = "https://api.upbit.com/v1/orderbook"
	restInterval = 5 * time.Second
)

// Upb is the Upbit exchange adapter.
type Upb struct {
	*base.Base
	pairs []domain.Pair
}

func New(ntf notify.Notifier) *Upb {
	return &Upb{Base: base.New(ntf)}
}

func (u *Upb) Name() string { return "upb" }

// toCode converts domain.Pair{Symbol:"btc", Market:"krw"} → "KRW-BTC" (Upbit format).
func toCode(p domain.Pair) string {
	return strings.ToUpper(p.Market) + "-" + strings.ToUpper(p.Symbol)
}

// fromCode converts "KRW-BTC" → domain.Pair{Symbol:"btc", Market:"krw"} (lowercase).
func fromCode(code string) domain.Pair {
	parts := strings.SplitN(code, "-", 2)
	if len(parts) != 2 {
		return domain.Pair{}
	}
	return domain.Pair{Market: strings.ToLower(parts[0]), Symbol: strings.ToLower(parts[1])}
}

type restUnit struct {
	AskPrice float64 `json:"ask_price"`
	BidPrice float64 `json:"bid_price"`
	AskSize  float64 `json:"ask_size"`
	BidSize  float64 `json:"bid_size"`
}

type restItem struct {
	Market         string     `json:"market"`
	Timestamp      int64      `json:"timestamp"`
	OrderbookUnits []restUnit `json:"orderbook_units"`
}

func (u *Upb) fetchSnapshot(p domain.Pair) (domain.Orderbook, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	url := fmt.Sprintf("%s?markets=%s", restURL, toCode(p))
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return domain.Orderbook{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == 429 {
		return domain.Orderbook{}, fmt.Errorf("rate limited")
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return domain.Orderbook{}, err
	}

	var items []restItem
	if err := json.Unmarshal(body, &items); err != nil || len(items) == 0 {
		log.Printf("upb [%s] REST parse error: %v | raw: %.200s", p.String(), err, body)
		return domain.Orderbook{}, fmt.Errorf("parse snapshot: %v", err)
	}

	item := items[0]
	bids := make([]domain.PriceLevel, 0, len(item.OrderbookUnits))
	asks := make([]domain.PriceLevel, 0, len(item.OrderbookUnits))
	for _, unit := range item.OrderbookUnits {
		bids = append(bids, domain.PriceLevel{
			Price:  fmt.Sprintf("%g", unit.BidPrice),
			Amount: fmt.Sprintf("%g", unit.BidSize),
		})
		asks = append(asks, domain.PriceLevel{
			Price:  fmt.Sprintf("%g", unit.AskPrice),
			Amount: fmt.Sprintf("%g", unit.AskSize),
		})
	}

	return domain.Orderbook{
		Exchange:  "upb",
		Source:    "R",
		Pair:      p,
		Bids:      bids,
		Asks:      asks,
		Timestamp: item.Timestamp,
	}, nil
}

// Connect seeds the cache then launches one REST poller per pair and the shared WS loop.
func (u *Upb) Connect(pairs []domain.Pair) error {
	u.pairs = pairs
	for _, p := range pairs {
		if ob, err := u.fetchSnapshot(p); err == nil {
			u.Store(ob)
		}
		u.StartRESTPoller(p, restInterval, u.fetchSnapshot)
	}
	go u.RunLoop("upb", u.connectAndRead)
	return nil
}

type wsUnit struct {
	AskPrice float64 `json:"ask_price"`
	BidPrice float64 `json:"bid_price"`
	AskSize  float64 `json:"ask_size"`
	BidSize  float64 `json:"bid_size"`
}

type wsMsg struct {
	Type           string   `json:"type"`
	Code           string   `json:"code"`
	Timestamp      int64    `json:"timestamp"`
	OrderbookUnits []wsUnit `json:"orderbook_units"`
}

// connectAndRead opens a WebSocket and reads until an error or done is closed.
func (u *Upb) connectAndRead(isReconnect bool) error {
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	u.NotifyReconnected("upb", isReconnect)

	codes := make([]string, len(u.pairs))
	for i, p := range u.pairs {
		codes[i] = toCode(p)
	}
	sub := []interface{}{
		map[string]string{"ticket": "bookstore-cd"},
		map[string]interface{}{"type": "orderbook", "codes": codes},
	}
	if err := conn.WriteJSON(sub); err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}

	for {
		select {
		case <-u.Done():
			return nil
		default:
		}

		conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}

		var d wsMsg
		if err := json.Unmarshal(raw, &d); err != nil || d.Type != "orderbook" {
			if err != nil {
				log.Printf("upb WS parse error: %v | raw: %.200s", err, raw)
			}
			continue
		}

		pair := fromCode(d.Code)
		bids := make([]domain.PriceLevel, 0, len(d.OrderbookUnits))
		asks := make([]domain.PriceLevel, 0, len(d.OrderbookUnits))
		for _, unit := range d.OrderbookUnits {
			bids = append(bids, domain.PriceLevel{
				Price:  fmt.Sprintf("%g", unit.BidPrice),
				Amount: fmt.Sprintf("%g", unit.BidSize),
			})
			asks = append(asks, domain.PriceLevel{
				Price:  fmt.Sprintf("%g", unit.AskPrice),
				Amount: fmt.Sprintf("%g", unit.AskSize),
			})
		}

		u.Store(domain.Orderbook{
			Exchange:  "upb",
			Source:    "W",
			Pair:      pair,
			Bids:      bids,
			Asks:      asks,
			Timestamp: d.Timestamp,
		})
	}
}
