package database

import (
	"context"

	"github.com/MEKA8545/remontada-livescore/backend/internal/cache"
)

// LoadMatchRecovery adapts the durable recovery read to the Redis recovery
// contract without changing the public HTTP API or duplicating SQL queries.
func (s *Store) LoadMatchRecovery(ctx context.Context, id int64) (cache.Recovery, error) {
	r, err := s.LoadRecovery(ctx, id)
	if err != nil {
		return cache.Recovery{}, err
	}
	return cache.Recovery{State: r.State, Events: r.Events, FinishedAt: r.FinishedAt}, nil
}

var _ cache.RecoveryLoader = (*Store)(nil)
