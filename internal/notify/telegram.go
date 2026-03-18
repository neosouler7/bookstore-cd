// Package notify provides a rate-limited Telegram alert notifier.
package notify

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"golang.org/x/time/rate"
)

// Notifier sends alert messages to a configured destination.
type Notifier interface {
	Send(ctx context.Context, msg string) error
	Close()
}

type telegramNotifier struct {
	token   string
	chatIDs []int64
	limiter *rate.Limiter
}

// New returns a Telegram notifier with a built-in token-bucket rate limiter.
// maxPerMin: max messages per minute (suggested: 20; Telegram hard limit is 30/s per chat).
func New(token string, chatIDs []int64, maxPerMin int) Notifier {
	r := rate.Every(time.Minute / time.Duration(maxPerMin))
	return &telegramNotifier{
		token:   token,
		chatIDs: chatIDs,
		limiter: rate.NewLimiter(r, maxPerMin),
	}
}

// nopNotifier is a no-op Notifier used when Telegram is disabled.
type nopNotifier struct{}

func (n *nopNotifier) Send(_ context.Context, _ string) error { return nil }
func (n *nopNotifier) Close()                                  {}

// NewNop returns a no-op notifier (used when telegram.enabled=false).
func NewNop() Notifier { return &nopNotifier{} }

// Send delivers msg to all configured Telegram chats.
// If the rate limit is exceeded the message is dropped and a warning is logged.
func (t *telegramNotifier) Send(ctx context.Context, msg string) error {
	if !t.limiter.Allow() {
		log.Printf("notify: rate limit reached, dropping: %s", msg)
		return nil
	}

	apiURL := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", t.token)
	var lastErr error
	for _, id := range t.chatIDs {
		body := url.Values{
			"chat_id": {fmt.Sprintf("%d", id)},
			"text":    {msg},
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL,
			strings.NewReader(body.Encode()))
		if err != nil {
			lastErr = fmt.Errorf("notify: build request: %w", err)
			continue
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("notify: send: %w", err)
			continue
		}
		resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("notify: telegram returned %d for chat %d", resp.StatusCode, id)
		}
	}
	return lastErr
}

func (t *telegramNotifier) Close() {}
