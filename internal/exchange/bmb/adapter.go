// Package bmb implements the Exchange interface for Bithumb spot orderbook.
// WebSocket: wss://pubwss.bithumb.com/pub/ws (one connection for all pairs)
// REST poll: GET https://api.bithumb.com/public/orderbook/{symbol}?count=50 (1s, concurrent with WS)
// Rate limit: lenient — 1s × 2 pairs is well within limits.
// Server timestamp: WS content carries "datetime" (unix microseconds string); converted to ms.
// REST response carries "data.timestamp" (unix milliseconds string).
package bmb

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/neosouler7/bookstore-cd/internal/domain"
	"github.com/neosouler7/bookstore-cd/internal/exchange/base"
	"github.com/neosouler7/bookstore-cd/internal/exchange/xutil"
	"github.com/neosouler7/bookstore-cd/internal/notify"
)

const (
	wsURL        = "wss://pubwss.bithumb.com/pub/ws"
	restURL      = "https://api.bithumb.com/public/orderbook"
	restInterval = time.Second
)

// Bmb is the Bithumb exchange adapter.
type Bmb struct {
	*base.Base
	pairs []domain.Pair
}

func New(ntf notify.Notifier) *Bmb {
	return &Bmb{Base: base.New(ntf)}
}

func (b *Bmb) Name() string { return "bmb" }

// toSymbol converts domain.Pair{Symbol:"btc", Market:"krw"} → "BTC_KRW" (Bithumb format).
func toSymbol(p domain.Pair) string {
	return strings.ToUpper(p.Symbol) + "_" + strings.ToUpper(p.Market)
}

// fromSymbol converts "BTC_KRW" → domain.Pair{Symbol:"btc", Market:"krw"} (lowercase).
func fromSymbol(sym string) domain.Pair {
	parts := strings.SplitN(sym, "_", 2)
	if len(parts) != 2 {
		return domain.Pair{}
	}
	return domain.Pair{Symbol: strings.ToLower(parts[0]), Market: strings.ToLower(parts[1])}
}

type restLevel struct {
	Price string `json:"price"`
	Qty   string `json:"quantity"`
}

type restData struct {
	Timestamp string      `json:"timestamp"` // unix ms as string
	Bids      []restLevel `json:"bids"`
	Asks      []restLevel `json:"asks"`
}

type restResponse struct {
	Status string   `json:"status"`
	Data   restData `json:"data"`
}

func (b *Bmb) fetchSnapshot(p domain.Pair) (domain.Orderbook, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	url := fmt.Sprintf("%s/%s?count=50", restURL, toSymbol(p))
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
		log.Printf("bmb [%s] REST parse error: %v | raw: %.200s", p.String(), err, body)
		return domain.Orderbook{}, err
	}
	if d.Status != "0000" {
		return domain.Orderbook{}, fmt.Errorf("bmb REST: status %s | raw: %.200s", d.Status, body)
	}

	bids := make([]domain.PriceLevel, 0, len(d.Data.Bids))
	for _, lv := range d.Data.Bids {
		bids = append(bids, domain.PriceLevel{Price: lv.Price, Amount: lv.Qty})
	}
	asks := make([]domain.PriceLevel, 0, len(d.Data.Asks))
	for _, lv := range d.Data.Asks {
		asks = append(asks, domain.PriceLevel{Price: lv.Price, Amount: lv.Qty})
	}

	ts, _ := strconv.ParseInt(d.Data.Timestamp, 10, 64)
	if ts == 0 {
		ts = time.Now().UnixMilli()
	}

	return domain.Orderbook{
		Exchange:  "bmb",
		Source:    "R",
		Pair:      p,
		Bids:      bids,
		Asks:      asks,
		Timestamp: ts,
	}, nil
}

// Connect seeds the cache then launches one REST poller per pair and the shared WS loop.
func (b *Bmb) Connect(pairs []domain.Pair) error {
	b.pairs = pairs
	for _, p := range pairs {
		if ob, err := b.fetchSnapshot(p); err == nil {
			b.Store(ob)
		}
		b.StartRESTPoller(p, restInterval, b.fetchSnapshot)
	}
	go b.RunLoop("bmb", b.connectAndRead)
	return nil
}

// contentMsg is the Bithumb WS content object.
// Datetime is the exchange timestamp in microseconds as a string.
// Asks/Bids are [][]string{price, quantity} (same format as Binance).
type contentMsg struct {
	Symbol   string     `json:"symbol"`
	Datetime string     `json:"datetime"` // microseconds as string; divide by 1000 for ms
	Asks     [][]string `json:"asks"`
	Bids     [][]string `json:"bids"`
}

// wsMsg is the Bithumb WS envelope.
type wsMsg struct {
	Type    string     `json:"type"`
	Content contentMsg `json:"content"`
}

// connectAndRead opens a WebSocket and reads until an error or done is closed.
func (b *Bmb) connectAndRead(isReconnect bool) error {
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	b.NotifyReconnected("bmb", isReconnect)

	symbols := make([]string, len(b.pairs))
	for i, p := range b.pairs {
		symbols[i] = toSymbol(p)
	}
	sub := map[string]interface{}{
		"type":    "orderbooksnapshot",
		"symbols": symbols,
	}
	if err := conn.WriteJSON(sub); err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}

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
		if err := json.Unmarshal(raw, &d); err != nil || d.Type != "orderbooksnapshot" {
			if err != nil {
				log.Printf("bmb WS parse error: %v | raw: %.200s", err, raw)
			}
			continue
		}

		// Datetime is microseconds as a string; convert to milliseconds.
		ts, _ := strconv.ParseInt(d.Content.Datetime, 10, 64)
		ts /= 1000
		if ts == 0 {
			ts = time.Now().UnixMilli()
		}

		pair := fromSymbol(d.Content.Symbol)
		if pair.Symbol == "" || pair.Market == "" {
			continue
		}
		b.Store(domain.Orderbook{
			Exchange:  "bmb",
			Source:    "W",
			Pair:      pair,
			Bids:      xutil.ParseLevels(d.Content.Bids),
			Asks:      xutil.ParseLevels(d.Content.Asks),
			Timestamp: ts,
		})
	}
}
