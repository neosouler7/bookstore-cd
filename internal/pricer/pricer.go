// Package pricer calculates effective execution prices by walking orderbook levels.
package pricer

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/neosouler7/bookstore-cd/internal/domain"
)

// PriceResult holds the outcome of a target-amount price calculation.
type PriceResult struct {
	TouchPrice  float64 // price of the last level touched when cumulative volume crosses the target
	FilledBase  float64 // total base asset (e.g. BTC) that would be filled
	FilledQuote float64 // total quote asset (e.g. KRW) that would be spent
	Partial     bool    // true if orderbook liquidity was insufficient
}

// CalcBuyPrice walks ask levels from best price upward, spending up to
// targetQuoteAmount of the quote asset (KRW, USDT, or BTC).
// Returns the price of the last level touched when cumulative quote cost crosses the target.
// Example: CalcBuyPrice(ob.Asks, 5_000_000) for a 5,000,000 KRW buy.
func CalcBuyPrice(asks []domain.PriceLevel, targetQuoteAmount float64) (PriceResult, error) {
	if targetQuoteAmount <= 0 {
		return PriceResult{}, errors.New("pricer: targetQuoteAmount must be positive")
	}

	remaining := targetQuoteAmount
	var totalBase, totalCost, touchPrice float64

	for _, level := range asks {
		price, err := strconv.ParseFloat(level.Price, 64)
		if err != nil {
			return PriceResult{}, fmt.Errorf("pricer: parse price %q: %w", level.Price, err)
		}
		qty, err := strconv.ParseFloat(level.Amount, 64)
		if err != nil {
			return PriceResult{}, fmt.Errorf("pricer: parse amount %q: %w", level.Amount, err)
		}

		touchPrice = price
		levelCost := price * qty
		if levelCost >= remaining {
			partialQty := remaining / price
			totalBase += partialQty
			totalCost += remaining
			remaining = 0
			break
		}
		totalBase += qty
		totalCost += levelCost
		remaining -= levelCost
	}

	if totalBase == 0 {
		return PriceResult{}, errors.New("pricer: no liquidity in orderbook")
	}

	return PriceResult{
		TouchPrice:  touchPrice,
		FilledBase:  totalBase,
		FilledQuote: totalCost,
		Partial:     remaining > 0,
	}, nil
}

// CalcSellPrice walks bid levels from best price downward until targetQuoteAmount
// of the quote asset has been received.
// Returns the price of the last level touched when cumulative quote value crosses the target.
// Example: CalcSellPrice(ob.Bids, 100) to sell BTC until 100 USDT is received.
func CalcSellPrice(bids []domain.PriceLevel, targetQuoteAmount float64) (PriceResult, error) {
	if targetQuoteAmount <= 0 {
		return PriceResult{}, errors.New("pricer: targetQuoteAmount must be positive")
	}

	remaining := targetQuoteAmount
	var totalBase, totalCost, touchPrice float64

	for _, level := range bids {
		price, err := strconv.ParseFloat(level.Price, 64)
		if err != nil {
			return PriceResult{}, fmt.Errorf("pricer: parse price %q: %w", level.Price, err)
		}
		qty, err := strconv.ParseFloat(level.Amount, 64)
		if err != nil {
			return PriceResult{}, fmt.Errorf("pricer: parse amount %q: %w", level.Amount, err)
		}

		touchPrice = price
		levelValue := price * qty
		if levelValue >= remaining {
			partialQty := remaining / price
			totalBase += partialQty
			totalCost += remaining
			remaining = 0
			break
		}
		totalBase += qty
		totalCost += levelValue
		remaining -= levelValue
	}

	if totalBase == 0 {
		return PriceResult{}, errors.New("pricer: no liquidity in orderbook")
	}

	return PriceResult{
		TouchPrice:  touchPrice,
		FilledBase:  totalBase,
		FilledQuote: totalCost,
		Partial:     remaining > 0,
	}, nil
}
