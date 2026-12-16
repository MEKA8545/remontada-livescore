package metrics

import (
	"context"
	"fmt"
	"strconv"
	"time"

	redis "github.com/redis/go-redis/v9"
)

// RedisBackend stores all counters in one hash and the start time in a key.
// Use the same *redis.Client / UniversalClient created by the Issue #4 cache
// constructor so the project has a single Redis connection mechanism.
type RedisBackend struct {
	client redis.UniversalClient
}

func NewRedisBackend(client redis.UniversalClient) *RedisBackend {
	return &RedisBackend{client: client}
}

func (b *RedisBackend) Incr(ctx context.Context, field string, delta int64) error {
	return b.client.HIncrBy(ctx, countersKey, field, delta).Err()
}

func (b *RedisBackend) Counters(ctx context.Context) (map[string]int64, error) {
	raw, err := b.client.HGetAll(ctx, countersKey).Result()
	if err != nil {
		return nil, err
	}
	out := make(map[string]int64, len(raw))
	for k, v := range raw {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("metrics counter %q: %w", k, err)
		}
		out[k] = n
	}
	return out, nil
}

// StartTime uses SETNX so the earliest writer wins across API instances.
func (b *RedisBackend) StartTime(ctx context.Context, now time.Time) (time.Time, error) {
	ms := now.UnixMilli()
	set, err := b.client.SetNX(ctx, startedAtKey, ms, 0).Result()
	if err != nil {
		return time.Time{}, err
	}
	if set {
		return now, nil
	}
	val, err := b.client.Get(ctx, startedAtKey).Int64()
	if err != nil {
		return time.Time{}, err
	}
	return time.UnixMilli(val).UTC(), nil
}

func (b *RedisBackend) MatchCount(ctx context.Context) (int64, error) {
	return b.client.SCard(ctx, matchIDsKey).Result()
}