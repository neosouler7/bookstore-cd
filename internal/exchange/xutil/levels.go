package xutil

import "github.com/neosouler7/bookstore-cd/internal/domain"

// ParseLevels converts a raw [][]string{price, amount} slice into domain.PriceLevel values.
func ParseLevels(raw [][]string) []domain.PriceLevel {
	levels := make([]domain.PriceLevel, 0, len(raw))
	for _, r := range raw {
		if len(r) < 2 {
			continue
		}
		levels = append(levels, domain.PriceLevel{Price: r[0], Amount: r[1]})
	}
	return levels
}
