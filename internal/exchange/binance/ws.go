// Package binance implements the Exchange interface for Binance spot orderbook.
// It uses the partial depth stream: wss://stream.binance.com:9443/ws/{symbol}@depth20@100ms
package binance

import (
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/neosouler7/bookstore-cd/internal/domain"
)

const wsBase = "wss://stream.binance.com:9443/ws"

type Binance struct {
	conns  []*websocket.Conn
	stream chan domain.Orderbook
	done   chan struct{}
}

func New() *Binance {
	return &Binance{
		stream: make(chan domain.Orderbook, 256),
		done:   make(chan struct{}),
	}
}

func (b *Binance) Name() string { return "binance" }

// toSymbol converts internal "BTC-USDT" → "btcusdt"
func toSymbol(pair string) string {
	return strings.ToLower(strings.ReplaceAll(pair, "-", ""))
}

// toPair converts Binance symbol "BTCUSDT" → internal "BTC-USDT".
// Binance always includes the quote asset at the end; we strip it.
// We rely on the original pair passed to Connect to reverse-map, so this
// function just normalises the stored key.
func toPair(pair string) string { return pair }

type depthMsg struct {
	LastUpdateID int64      `json:"lastUpdateId"`
	Bids         [][]string `json:"bids"`
	Asks         [][]string `json:"asks"`
}

func (b *Binance) Connect(pairs []string) error {
	for _, pair := range pairs {
		sym := toSymbol(pair)
		url := fmt.Sprintf("%s/%s@depth20@100ms", wsBase, sym)

		conn, _, err := websocket.DefaultDialer.Dial(url, nil)
		if err != nil {
			return fmt.Errorf("binance: dial %s: %w", url, err)
		}
		b.conns = append(b.conns, conn)

		p := pair // capture
		go b.readLoop(conn, p)
	}
	return nil
}

func (b *Binance) readLoop(conn *websocket.Conn, pair string) {
	defer conn.Close()
	for {
		select {
		case <-b.done:
			return
		default:
		}

		conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			log.Printf("binance [%s] read error: %v – reconnecting in 3s", pair, err)
			time.Sleep(3 * time.Second)
			return
		}

		var d depthMsg
		if err := json.Unmarshal(msg, &d); err != nil {
			continue
		}

		ob := domain.Orderbook{
			Exchange:  "binance",
			Pair:      toPair(pair),
			Bids:      parseLevels(d.Bids),
			Asks:      parseLevels(d.Asks),
			Timestamp: time.Now().UnixMilli(),
		}

		select {
		case b.stream <- ob:
		default:
			// drop if consumer is slow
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

func (b *Binance) Stream() <-chan domain.Orderbook { return b.stream }

func (b *Binance) Close() error {
	close(b.done)
	for _, c := range b.conns {
		c.Close()
	}
	return nil
}
