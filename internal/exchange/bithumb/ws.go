// Package bithumb implements the Exchange interface for Bithumb spot orderbook.
// WebSocket: wss://pubwss.bithumb.com/pub/ws
// Subscribe: {"type":"orderbooksnapshot","symbols":["BTC_KRW"]}
package bithumb

import (
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/neosouler7/bookstore-cd/internal/domain"
)

const wsURL = "wss://pubwss.bithumb.com/pub/ws"

type Bithumb struct {
	conn   *websocket.Conn
	stream chan domain.Orderbook
	done   chan struct{}
}

func New() *Bithumb {
	return &Bithumb{
		stream: make(chan domain.Orderbook, 256),
		done:   make(chan struct{}),
	}
}

func (b *Bithumb) Name() string { return "bithumb" }

// toSymbol converts internal "BTC-KRW" → "BTC_KRW"
func toSymbol(pair string) string {
	return strings.ReplaceAll(pair, "-", "_")
}

// fromSymbol converts "BTC_KRW" → "BTC-KRW"
func fromSymbol(sym string) string {
	return strings.ReplaceAll(sym, "_", "-")
}

type listItem struct {
	Symbol    string `json:"symbol"`
	OrderType string `json:"orderType"` // "ask" or "bid"
	Price     string `json:"price"`
	Quantity  string `json:"quantity"`
}

type contentMsg struct {
	List     []listItem `json:"list"`
	Datetime string     `json:"datetime"`
}

type wsMsg struct {
	Type    string     `json:"type"`
	Content contentMsg `json:"content"`
}

func (b *Bithumb) Connect(pairs []string) error {
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		return fmt.Errorf("bithumb: dial: %w", err)
	}
	b.conn = conn

	symbols := make([]string, len(pairs))
	for i, p := range pairs {
		symbols[i] = toSymbol(p)
	}

	sub := map[string]interface{}{
		"type":    "orderbooksnapshot",
		"symbols": symbols,
	}
	if err := conn.WriteJSON(sub); err != nil {
		return fmt.Errorf("bithumb: subscribe: %w", err)
	}

	go b.readLoop()
	return nil
}

func (b *Bithumb) readLoop() {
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
			log.Printf("bithumb read error: %v", err)
			return
		}

		var d wsMsg
		if err := json.Unmarshal(msg, &d); err != nil || d.Type != "orderbooksnapshot" {
			continue
		}

		// Group by symbol
		bySymbol := map[string]*domain.Orderbook{}
		for _, item := range d.Content.List {
			pair := fromSymbol(item.Symbol)
			ob, ok := bySymbol[pair]
			if !ok {
				ob = &domain.Orderbook{
					Exchange:  "bithumb",
					Pair:      pair,
					Timestamp: time.Now().UnixMilli(),
				}
				bySymbol[pair] = ob
			}
			level := domain.PriceLevel{Price: item.Price, Amount: item.Quantity}
			if item.OrderType == "ask" {
				ob.Asks = append(ob.Asks, level)
			} else {
				ob.Bids = append(ob.Bids, level)
			}
		}

		for _, ob := range bySymbol {
			select {
			case b.stream <- *ob:
			default:
			}
		}
	}
}

func (b *Bithumb) Stream() <-chan domain.Orderbook { return b.stream }

func (b *Bithumb) Close() error {
	close(b.done)
	if b.conn != nil {
		b.conn.Close()
	}
	return nil
}
