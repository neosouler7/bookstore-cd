// Package kbt implements the Exchange interface for Korbit spot orderbook.
// WebSocket: wss://ws-api.korbit.co.kr/v2/public (one connection for all pairs)
// REST poll: GET https://api.korbit.co.kr/v1/orderbook?currency_pair=btc_krw (1s, concurrent with WS)
// Rate limit: 50 req/s — 1s interval with 2 pairs uses 2 req/s, well within limit.
// Server timestamp: WS data carries "timestamp" (unix ms); REST response also has "timestamp".
// Subscribe message: [{"method":"subscribe","type":"orderbook","symbols":["btc_krw"]}]
package kbt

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
	wsURL        = "wss://ws-api.korbit.co.kr/v2/public"
	restURL      = "https://api.korbit.co.kr/v1/orderbook"
	restInterval = time.Second
)

// Kbt is the Korbit exchange adapter.
type Kbt struct {
	*base.Base
	pairs []domain.Pair
}

func New(ntf notify.Notifier) *Kbt {
	return &Kbt{Base: base.New(ntf)}
}

func (k *Kbt) Name() string { return "kbt" }

// toSymbol converts domain.Pair{Symbol:"btc", Market:"krw"} → "btc_krw" (Korbit format).
func toSymbol(p domain.Pair) string { return p.Symbol + "_" + p.Market }

// fromSymbol converts "btc_krw" → domain.Pair{Symbol:"btc", Market:"krw"} (lowercase).
func fromSymbol(sym string) domain.Pair {
	parts := strings.SplitN(sym, "_", 2)
	if len(parts) != 2 {
		return domain.Pair{}
	}
	return domain.Pair{Symbol: parts[0], Market: parts[1]}
}

type restResponse struct {
	Timestamp int64      `json:"timestamp"`
	Bids      [][]string `json:"bids"`
	Asks      [][]string `json:"asks"`
}

func (k *Kbt) fetchSnapshot(p domain.Pair) (domain.Orderbook, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	url := fmt.Sprintf("%s?currency_pair=%s", restURL, toSymbol(p))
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
		log.Printf("kbt [%s] REST parse error: %v | raw: %.200s", p.String(), err, body)
		return domain.Orderbook{}, err
	}

	return domain.Orderbook{
		Exchange:  "kbt",
		Source:    "R",
		Pair:      p,
		Bids:      xutil.ParseLevels(d.Bids),
		Asks:      xutil.ParseLevels(d.Asks),
		Timestamp: d.Timestamp,
	}, nil
}

// Connect seeds the cache then launches one REST poller per pair and the shared WS loop.
func (k *Kbt) Connect(pairs []domain.Pair) error {
	k.pairs = pairs
	for _, p := range pairs {
		if ob, err := k.fetchSnapshot(p); err == nil {
			k.Store(ob)
		}
		k.StartRESTPoller(p, restInterval, k.fetchSnapshot)
	}
	go k.RunLoop("kbt", k.connectAndRead)
	return nil
}

type subscribeMsg struct {
	Method  string   `json:"method"`
	Type    string   `json:"type"`
	Symbols []string `json:"symbols"`
}

type wsLevel struct {
	Price  string `json:"price"`
	Amount string `json:"amount"`
}

type wsData struct {
	Symbol    string    `json:"symbol"`
	Timestamp int64     `json:"timestamp"` // unix ms from exchange
	Bids      []wsLevel `json:"bids"`
	Asks      []wsLevel `json:"asks"`
}

type wsMsg struct {
	Type string `json:"type"`
	Data wsData `json:"data"`
}

// connectAndRead opens a WebSocket and reads until an error or done is closed.
func (k *Kbt) connectAndRead(isReconnect bool) error {
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	k.NotifyReconnected("kbt", isReconnect)

	symbols := make([]string, len(k.pairs))
	for i, p := range k.pairs {
		symbols[i] = toSymbol(p)
	}
	sub := []subscribeMsg{{
		Method:  "subscribe",
		Type:    "orderbook",
		Symbols: symbols,
	}}
	if err := conn.WriteJSON(sub); err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}

	for {
		select {
		case <-k.Done():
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
				log.Printf("kbt WS parse error: %v | raw: %.200s", err, raw)
			}
			continue
		}

		pair := fromSymbol(d.Data.Symbol)
		if pair.Symbol == "" || pair.Market == "" {
			continue
		}
		bids := make([]domain.PriceLevel, 0, len(d.Data.Bids))
		asks := make([]domain.PriceLevel, 0, len(d.Data.Asks))
		for _, lv := range d.Data.Bids {
			bids = append(bids, domain.PriceLevel{Price: lv.Price, Amount: lv.Amount})
		}
		for _, lv := range d.Data.Asks {
			asks = append(asks, domain.PriceLevel{Price: lv.Price, Amount: lv.Amount})
		}

		ts := d.Data.Timestamp
		if ts == 0 {
			ts = time.Now().UnixMilli()
		}

		k.Store(domain.Orderbook{
			Exchange:  "kbt",
			Source:    "W",
			Pair:      pair,
			Bids:      bids,
			Asks:      asks,
			Timestamp: ts,
		})
	}
}
