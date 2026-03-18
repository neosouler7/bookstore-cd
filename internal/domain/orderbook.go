package domain

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Pair identifies a trading pair by its market (quote) and symbol (base) assets.
// Both fields are stored lowercase (e.g. Symbol="btc", Market="usdt").
type Pair struct {
	Market string // quote asset, lowercase: "usdt", "krw"
	Symbol string // base asset, lowercase:  "btc", "eth"
}

// String returns the canonical "market:symbol" representation (e.g. "usdt:btc").
// This is used as the suffix in Redis keys: orderbook:{exchange}:{market}:{symbol}.
func (p Pair) String() string { return p.Market + ":" + p.Symbol }

// MarshalJSON encodes the pair as a plain string to keep the Redis payload flat.
func (p Pair) MarshalJSON() ([]byte, error) { return json.Marshal(p.String()) }

// UnmarshalJSON decodes a "market:symbol" string into Pair fields.
func (p *Pair) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	parts := strings.SplitN(s, ":", 2)
	if len(parts) != 2 {
		return fmt.Errorf("domain: invalid pair %q", s)
	}
	p.Market = strings.ToLower(parts[0])
	p.Symbol = strings.ToLower(parts[1])
	return nil
}

// PriceLevel represents a single price/quantity entry in the orderbook.
type PriceLevel struct {
	Price  string `json:"price"`
	Amount string `json:"amount"`
}

// Orderbook is the normalized orderbook snapshot from any exchange.
type Orderbook struct {
	Exchange  string       `json:"exchange"`
	Pair      Pair         `json:"pair"`
	Source    string       `json:"source"`    // "W" = WebSocket, "R" = REST
	Bids      []PriceLevel `json:"bids"`      // sorted descending by price
	Asks      []PriceLevel `json:"asks"`      // sorted ascending by price
	Timestamp int64        `json:"timestamp"` // unix milliseconds
}
