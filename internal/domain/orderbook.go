package domain

// PriceLevel represents a single price/quantity entry in the orderbook.
type PriceLevel struct {
	Price  string `json:"price"`
	Amount string `json:"amount"`
}

// Orderbook is the normalized orderbook snapshot from any exchange.
type Orderbook struct {
	Exchange  string       `json:"exchange"`
	Pair      string       `json:"pair"` // internal format: BASE-QUOTE (e.g. BTC-USDT, BTC-KRW)
	Bids      []PriceLevel `json:"bids"` // sorted descending by price
	Asks      []PriceLevel `json:"asks"` // sorted ascending by price
	Timestamp int64        `json:"timestamp"` // unix milliseconds
}
