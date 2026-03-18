// Package korbit implements the Exchange interface for Korbit via REST polling.
// Korbit does not provide a public WebSocket orderbook feed, so we poll at
// the configured interval (default 1 s).
// REST endpoint: GET https://api.korbit.co.kr/v1/orderbook?currency_pair=btc_krw
package korbit

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/neosouler7/bookstore-cd/internal/domain"
)

const baseURL = "https://api.korbit.co.kr/v1/orderbook"

type Korbit struct {
	stream       chan domain.Orderbook
	done         chan struct{}
	pollInterval time.Duration
}

func New(pollInterval time.Duration) *Korbit {
	if pollInterval <= 0 {
		pollInterval = time.Second
	}
	return &Korbit{
		stream:       make(chan domain.Orderbook, 256),
		done:         make(chan struct{}),
		pollInterval: pollInterval,
	}
}

func (k *Korbit) Name() string { return "korbit" }

// toCurrencyPair converts internal "BTC-KRW" → "btc_krw"
func toCurrencyPair(pair string) string {
	return strings.ToLower(strings.ReplaceAll(pair, "-", "_"))
}

type apiResponse struct {
	Timestamp int64      `json:"timestamp"`
	Bids      [][]string `json:"bids"`
	Asks      [][]string `json:"asks"`
}

func (k *Korbit) Connect(pairs []string) error {
	for _, pair := range pairs {
		p := pair
		go k.pollLoop(p)
	}
	return nil
}

func (k *Korbit) pollLoop(pair string) {
	ticker := time.NewTicker(k.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-k.done:
			return
		case <-ticker.C:
			ob, err := k.fetch(pair)
			if err != nil {
				log.Printf("korbit [%s] fetch error: %v", pair, err)
				continue
			}
			select {
			case k.stream <- *ob:
			default:
			}
		}
	}
}

func (k *Korbit) fetch(pair string) (*domain.Orderbook, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	url := fmt.Sprintf("%s?currency_pair=%s", baseURL, toCurrencyPair(pair))
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var d apiResponse
	if err := json.Unmarshal(body, &d); err != nil {
		return nil, err
	}

	return &domain.Orderbook{
		Exchange:  "korbit",
		Pair:      pair,
		Bids:      parseLevels(d.Bids),
		Asks:      parseLevels(d.Asks),
		Timestamp: d.Timestamp,
	}, nil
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

func (k *Korbit) Stream() <-chan domain.Orderbook { return k.stream }

func (k *Korbit) Close() error {
	close(k.done)
	return nil
}
