package config

import (
	"os"
	"strings"

	"github.com/neosouler7/bookstore-cd/internal/domain"
	"gopkg.in/yaml.v3"
)

type RedisConfig struct {
	Addr     string `yaml:"addr"`
	Password string `yaml:"password"`
	DB       int    `yaml:"db"`
}

type TelegramConfig struct {
	Token   string  `yaml:"token"`
	ChatIDs []int64 `yaml:"chat_id"`
	Enabled bool    `yaml:"enabled"`
}

// PairTarget holds the buy/sell target amounts for a single pair.
// Buy is the quote amount to spend (e.g. 100 USDT, 5_000_000 KRW).
// Sell is the base amount to sell (e.g. 0.001 BTC).
type PairTarget struct {
	Buy  float64 `yaml:"buy"`
	Sell float64 `yaml:"sell"`
}

// ExchangeConfig holds per-exchange settings.
// Markets maps quote asset → symbol → PairTarget, e.g. {"USDT": {"BTC": {Buy:100, Sell:0.001}}}.
type ExchangeConfig struct {
	Enabled bool                               `yaml:"enabled"`
	Markets map[string]map[string]PairTarget   `yaml:"markets"`
}

// Pairs expands the Markets map into a flat slice of domain.Pair values.
// Both Market and Symbol are normalized to lowercase.
func (e ExchangeConfig) Pairs() []domain.Pair {
	var pairs []domain.Pair
	for market, symbols := range e.Markets {
		for symbol := range symbols {
			pairs = append(pairs, domain.Pair{
				Market: strings.ToLower(market),
				Symbol: strings.ToLower(symbol),
			})
		}
	}
	return pairs
}

// Target returns the configured buy/sell targets for the given pair.
// Returns zero values if the pair is not found.
func (e ExchangeConfig) Target(p domain.Pair) PairTarget {
	symbols, ok := e.Markets[strings.ToUpper(p.Market)]
	if !ok {
		return PairTarget{}
	}
	return symbols[strings.ToUpper(p.Symbol)]
}

type Config struct {
	Redis     RedisConfig               `yaml:"redis"`
	Telegram  TelegramConfig            `yaml:"telegram"`
	Exchanges map[string]ExchangeConfig `yaml:"exchanges"`
}

func Load(path string) (*Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var cfg Config
	if err := yaml.NewDecoder(f).Decode(&cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}
