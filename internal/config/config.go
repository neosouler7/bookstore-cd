package config

import (
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type RedisConfig struct {
	Addr     string `yaml:"addr"`
	Password string `yaml:"password"`
	DB       int    `yaml:"db"`
}

type ExchangeConfig struct {
	Enabled      bool          `yaml:"enabled"`
	Pairs        []string      `yaml:"pairs"`
	PollInterval time.Duration `yaml:"poll_interval"` // only for REST-based exchanges
}

type Config struct {
	Redis     RedisConfig               `yaml:"redis"`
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
