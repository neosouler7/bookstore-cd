// Package upbit implements the Exchange interface for Upbit spot orderbook.
// WebSocket: wss://api.upbit.com/websocket/v1
// Subscription msg: [{"ticket":"bookstore"},{"type":"orderbook","codes":["KRW-BTC"]}]
package upbit

import (
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/neosouler7/bookstore-cd/internal/domain"
)

const wsURL = "wss://api.upbit.com/websocket/v1"

type Upbit struct {
	conn   *websocket.Conn
	stream chan domain.Orderbook
	done   chan struct{}
}

func New() *Upbit {
	return &Upbit{
		stream: make(chan domain.Orderbook, 256),
		done:   make(chan struct{}),
	}
}

func (u *Upbit) Name() string { return "upbit" }

// toCode converts internal "BTC-KRW" → Upbit code "KRW-BTC" (base/quote swapped).
func toCode(pair string) string {
	parts := strings.SplitN(pair, "-", 2)
	if len(parts) != 2 {
		return pair
	}
	return parts[1] + "-" + parts[0]
}

// fromCode converts Upbit "KRW-BTC" → internal "BTC-KRW".
func fromCode(code string) string {
	parts := strings.SplitN(code, "-", 2)
	if len(parts) != 2 {
		return code
	}
	return parts[1] + "-" + parts[0]
}

type orderbookUnit struct {
	AskPrice float64 `json:"ask_price"`
	BidPrice float64 `json:"bid_price"`
	AskSize  float64 `json:"ask_size"`
	BidSize  float64 `json:"bid_size"`
}

type orderbookMsg struct {
	Type           string          `json:"type"`
	Code           string          `json:"code"`
	Timestamp      int64           `json:"timestamp"`
	OrderbookUnits []orderbookUnit `json:"orderbook_units"`
}

func (u *Upbit) Connect(pairs []string) error {
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		return fmt.Errorf("upbit: dial: %w", err)
	}
	u.conn = conn

	codes := make([]string, len(pairs))
	for i, p := range pairs {
		codes[i] = toCode(p)
	}

	sub := []interface{}{
		map[string]string{"ticket": "bookstore-cd"},
		map[string]interface{}{"type": "orderbook", "codes": codes},
	}
	if err := conn.WriteJSON(sub); err != nil {
		return fmt.Errorf("upbit: subscribe: %w", err)
	}

	go u.readLoop()
	return nil
}

func (u *Upbit) readLoop() {
	defer u.conn.Close()
	for {
		select {
		case <-u.done:
			return
		default:
		}

		u.conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		_, msg, err := u.conn.ReadMessage()
		if err != nil {
			log.Printf("upbit read error: %v", err)
			return
		}

		var d orderbookMsg
		if err := json.Unmarshal(msg, &d); err != nil || d.Type != "orderbook" {
			continue
		}

		bids := make([]domain.PriceLevel, 0, len(d.OrderbookUnits))
		asks := make([]domain.PriceLevel, 0, len(d.OrderbookUnits))
		for _, u := range d.OrderbookUnits {
			bids = append(bids, domain.PriceLevel{
				Price:  fmt.Sprintf("%g", u.BidPrice),
				Amount: fmt.Sprintf("%g", u.BidSize),
			})
			asks = append(asks, domain.PriceLevel{
				Price:  fmt.Sprintf("%g", u.AskPrice),
				Amount: fmt.Sprintf("%g", u.AskSize),
			})
		}

		ob := domain.Orderbook{
			Exchange:  "upbit",
			Pair:      fromCode(d.Code),
			Bids:      bids,
			Asks:      asks,
			Timestamp: d.Timestamp,
		}

		select {
		case u.stream <- ob:
		default:
		}
	}
}

func (u *Upbit) Stream() <-chan domain.Orderbook { return u.stream }

func (u *Upbit) Close() error {
	close(u.done)
	if u.conn != nil {
		u.conn.Close()
	}
	return nil
}
