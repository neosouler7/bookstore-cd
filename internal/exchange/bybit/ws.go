// Package bybit implements the Exchange interface for Bybit spot orderbook.
// WebSocket: wss://stream.bybit.com/v5/public/spot
// Subscribe: {"op":"subscribe","args":["orderbook.50.BTCUSDT"]}
package bybit

import (
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/neosouler7/bookstore-cd/internal/domain"
)

const wsURL = "wss://stream.bybit.com/v5/public/spot"

type Bybit struct {
	conn   *websocket.Conn
	stream chan domain.Orderbook
	done   chan struct{}
	// reverse map: bybit symbol → internal pair
	symToPair map[string]string
}

func New() *Bybit {
	return &Bybit{
		stream:    make(chan domain.Orderbook, 256),
		done:      make(chan struct{}),
		symToPair: map[string]string{},
	}
}

func (b *Bybit) Name() string { return "bybit" }

// toSymbol converts internal "BTC-USDT" → "BTCUSDT"
func toSymbol(pair string) string {
	return strings.ReplaceAll(pair, "-", "")
}

type orderbookData struct {
	Symbol string     `json:"s"`
	Bids   [][]string `json:"b"`
	Asks   [][]string `json:"a"`
}

type wsMsg struct {
	Topic string        `json:"topic"`
	Type  string        `json:"type"`
	Ts    int64         `json:"ts"`
	Data  orderbookData `json:"data"`
}

type pingMsg struct {
	Op string `json:"op"`
}

func (b *Bybit) Connect(pairs []string) error {
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		return fmt.Errorf("bybit: dial: %w", err)
	}
	b.conn = conn

	args := make([]string, len(pairs))
	for i, p := range pairs {
		sym := toSymbol(p)
		b.symToPair[sym] = p
		args[i] = "orderbook.50." + sym
	}

	sub := map[string]interface{}{"op": "subscribe", "args": args}
	if err := conn.WriteJSON(sub); err != nil {
		return fmt.Errorf("bybit: subscribe: %w", err)
	}

	go b.pingLoop()
	go b.readLoop()
	return nil
}

// pingLoop keeps the connection alive (Bybit requires ping every 20s).
func (b *Bybit) pingLoop() {
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-b.done:
			return
		case <-ticker.C:
			if err := b.conn.WriteJSON(pingMsg{Op: "ping"}); err != nil {
				log.Printf("bybit ping error: %v", err)
				return
			}
		}
	}
}

func (b *Bybit) readLoop() {
	defer b.conn.Close()
	for {
		select {
		case <-b.done:
			return
		default:
		}

		b.conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		_, msg, err := b.conn.ReadMessage()
		if err != nil {
			log.Printf("bybit read error: %v", err)
			return
		}

		var d wsMsg
		if err := json.Unmarshal(msg, &d); err != nil || d.Topic == "" {
			continue
		}

		pair, ok := b.symToPair[d.Data.Symbol]
		if !ok {
			continue
		}

		ob := domain.Orderbook{
			Exchange:  "bybit",
			Pair:      pair,
			Bids:      parseLevels(d.Data.Bids),
			Asks:      parseLevels(d.Data.Asks),
			Timestamp: d.Ts,
		}

		select {
		case b.stream <- ob:
		default:
		}
	}
}

func parseLevels(raw [][]string) []domain.PriceLevel {
	levels := make([]domain.PriceLevel, 0, len(raw))
	for _, r := range raw {
		if len(r) < 2 {
			continue
		}
		levels = append(levels, domain.PriceLevel{Price: r[0], Amount: r[1]})
	}
	return levels
}

func (b *Bybit) Stream() <-chan domain.Orderbook { return b.stream }

func (b *Bybit) Close() error {
	close(b.done)
	if b.conn != nil {
		b.conn.Close()
	}
	return nil
}
