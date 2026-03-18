package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/neosouler7/bookstore-cd/internal/config"
	"github.com/neosouler7/bookstore-cd/internal/domain"
	"github.com/neosouler7/bookstore-cd/internal/exchange"
	"github.com/neosouler7/bookstore-cd/internal/exchange/bin"
	"github.com/neosouler7/bookstore-cd/internal/exchange/bmb"
	"github.com/neosouler7/bookstore-cd/internal/exchange/byb"
	"github.com/neosouler7/bookstore-cd/internal/exchange/kbt"
	"github.com/neosouler7/bookstore-cd/internal/exchange/upb"
	"github.com/neosouler7/bookstore-cd/internal/notify"
	"github.com/neosouler7/bookstore-cd/internal/pricer"
	"github.com/neosouler7/bookstore-cd/internal/publisher"
)

// pairStats accumulates publish latency metrics for one exchange+pair window.
type pairStats struct {
	count     int64
	totalMs   int64
	lastMs    int64
	lastAsk   float64
	lastBid   float64
	lastTs    int64
}

func main() {
	cfgPath := flag.String("config", "configs/config.yaml", "path to config file")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	pub := publisher.New(cfg.Redis.Addr, cfg.Redis.Password, cfg.Redis.DB)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := pub.Ping(ctx); err != nil {
		log.Fatalf("redis ping: %v", err)
	}
	log.Printf("connected to Redis at %s", cfg.Redis.Addr)

	// Build Telegram notifier.
	var ntf notify.Notifier
	if cfg.Telegram.Enabled && cfg.Telegram.Token != "" {
		ntf = notify.New(cfg.Telegram.Token, cfg.Telegram.ChatIDs, 20)
	} else {
		ntf = notify.NewNop()
	}
	defer ntf.Close()

	exchanges := buildExchanges(cfg, ntf)
	if len(exchanges) == 0 {
		log.Fatal("no exchanges enabled in config")
	}

	names := make([]string, len(exchanges))
	for i, ex := range exchanges {
		names[i] = ex.Name()
	}
	startMsg := fmt.Sprintf("[bookstore-cd] collector started (%s)", strings.Join(names, ", "))
	log.Println(startMsg)
	_ = ntf.Send(ctx, startMsg)

	// Stats map: key "exchange:pair" → accumulated latency metrics.
	var statsMu sync.Mutex
	stats := map[string]*pairStats{}

	merged := fanIn(exchanges)

	// Publish loop: forward orderbooks to Redis and track latency stats.
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case ob, ok := <-merged:
				if !ok {
					return
				}
				latencyMs := time.Now().UnixMilli() - ob.Timestamp

				// Calculate compact ask/bid prices from configured targets.
				var askAvg, bidAvg float64
				if ecfg, ok := cfg.Exchanges[ob.Exchange]; ok {
					t := ecfg.Target(ob.Pair)
					if t.Buy > 0 {
						if r, err := pricer.CalcBuyPrice(ob.Asks, t.Buy); err == nil {
							askAvg = r.TouchPrice
						}
					}
					if t.Sell > 0 {
						if r, err := pricer.CalcSellPrice(ob.Bids, t.Sell); err == nil {
							bidAvg = r.TouchPrice
						}
					}
				}
				compact := fmt.Sprintf("%s:%.2f:%.2f:%d", ob.Source, askAvg, bidAvg, ob.Timestamp)

				if err := pub.Publish(ctx, ob, compact); err != nil {
					log.Printf("publish error [%s/%s]: %v", ob.Exchange, ob.Pair, err)
					continue
				}
				key := ob.Exchange + ":" + ob.Pair.String()
				statsMu.Lock()
				s, ok := stats[key]
				if !ok {
					s = &pairStats{}
					stats[key] = s
				}
				s.count++
				s.totalMs += latencyMs
				s.lastMs = latencyMs
				s.lastAsk = askAvg
				s.lastBid = bidAvg
				s.lastTs = ob.Timestamp
				statsMu.Unlock()
			}
		}
	}()

	// Stats logger: prints per-pair summary every 10s, then resets counters.
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				statsMu.Lock()
				for key, s := range stats {
					if s.count == 0 {
						continue
					}
					avg := s.totalMs / s.count
					log.Printf("[stats] %-24s count=%d  avg=%dms  last=%dms  ask=%.2f  bid=%.2f  ts=%d",
						key, s.count, avg, s.lastMs, s.lastAsk, s.lastBid, s.lastTs)
					stats[key] = &pairStats{}
				}
				statsMu.Unlock()
			}
		}
	}()

	// Latency watchdog: alerts via Telegram if any pair's snapshot is stale.
	const latencyThreshold = 30 * time.Second
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				for _, ex := range exchanges {
					for _, pair := range pairsForExchange(ex, cfg) {
						ob, ok := ex.Latest(pair)
						if !ok {
							continue
						}
						age := time.Duration(time.Now().UnixMilli()-ob.Timestamp) * time.Millisecond
						if age > latencyThreshold {
							msg := fmt.Sprintf("[bookstore-cd] latency: %s:%s last update %ds ago",
								ex.Name(), pair.String(), int(age.Seconds()))
							log.Println(msg)
							_ = ntf.Send(ctx, msg)
						}
					}
				}
			}
		}
	}()

	log.Println("collector running – press Ctrl+C to stop")

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	s := <-sig

	stopMsg := fmt.Sprintf("[bookstore-cd] collector stopping (signal: %s)", s)
	log.Println(stopMsg)
	_ = ntf.Send(context.Background(), stopMsg)

	cancel()
	for _, ex := range exchanges {
		ex.Close()
	}
	pub.Close()
}

// pairsForExchange returns the configured pairs for the given exchange.
func pairsForExchange(ex exchange.Exchange, cfg *config.Config) []domain.Pair {
	ecfg, ok := cfg.Exchanges[ex.Name()]
	if !ok {
		return nil
	}
	return ecfg.Pairs()
}

func buildExchanges(cfg *config.Config, ntf notify.Notifier) []exchange.Exchange {
	builders := []struct {
		key string
		new func() exchange.Exchange
	}{
		{"bin", func() exchange.Exchange { return bin.New(ntf) }},
		{"upb", func() exchange.Exchange { return upb.New(ntf) }},
		{"bmb", func() exchange.Exchange { return bmb.New(ntf) }},
		{"byb", func() exchange.Exchange { return byb.New(ntf) }},
		{"kbt", func() exchange.Exchange { return kbt.New(ntf) }},
	}

	var result []exchange.Exchange
	for _, b := range builders {
		ecfg, ok := cfg.Exchanges[b.key]
		if !ok || !ecfg.Enabled {
			continue
		}
		ex := b.new()
		pairs := ecfg.Pairs()
		if err := ex.Connect(pairs); err != nil {
			log.Printf("%s connect error: %v", b.key, err)
			continue
		}
		log.Printf("%s connected (%d pairs)", b.key, len(pairs))
		result = append(result, ex)
	}
	return result
}

// fanIn merges N exchange streams into one channel.
func fanIn(exchanges []exchange.Exchange) <-chan domain.Orderbook {
	out := make(chan domain.Orderbook, 1024)
	var wg sync.WaitGroup
	for _, ex := range exchanges {
		wg.Add(1)
		stream := ex.Stream()
		go func() {
			defer wg.Done()
			for ob := range stream {
				out <- ob
			}
		}()
	}
	go func() {
		wg.Wait()
		close(out)
	}()
	return out
}
