// Package cache implements the single-node Redis storage contract for live scores.
package cache

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/redis/go-redis/v9"
)

// Store uses a shared client. The caller owns its lifetime.
type Store struct{ client *redis.Client }

// NewClient honors the scaffold's REDIS_ADDR; REDIS_URL optionally overrides it.
// Disable implicit command retries: a timed-out write may already have executed.
func NewClient(addr string) (*redis.Client, error) {
	var opt *redis.Options
	var err error
	if raw := os.Getenv("REDIS_URL"); raw != "" {
		opt, err = redis.ParseURL(raw)
		if err != nil {
			return nil, fmt.Errorf("invalid REDIS_URL: %w", err)
		}
	} else {
		if addr == "" {
			addr = "localhost:6379"
		}
		opt = &redis.Options{Addr: addr, Password: os.Getenv("REDIS_PASSWORD")}
	}
	opt.DialTimeout = 3 * time.Second
	opt.ReadTimeout = 2 * time.Second
	opt.WriteTimeout = 2 * time.Second
	opt.PoolTimeout = 3 * time.Second
	opt.ContextTimeoutEnabled = true
	opt.MaxRetries = -1
	return redis.NewClient(opt), nil
}
func New(client *redis.Client) *Store { return &Store{client: client} }
func (s *Store) Ping(ctx context.Context) error {
	if err := s.client.Ping(ctx).Err(); err != nil {
		return unavailable(err)
	}
	return nil
}
func unavailable(err error) error { return fmt.Errorf("%w: %v", contracts.ErrUnavailable, err) }

var _ contracts.HealthChecker = (*Store)(nil)
var _ contracts.MatchCache = (*Store)(nil)
var _ contracts.TimelineReader = (*Store)(nil)
