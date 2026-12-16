package database

import (
	"context"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
)

// Next reserves one sequence number durably per match.
// Concurrent requests serialize on the PostgreSQL primary-key row.
// Gaps are possible when a Kafka publish fails; numbers are never reused.
func (s *Store) Next(ctx context.Context, matchID int64) (int64, error) {
	var seq int64
	err := s.pool.QueryRow(ctx, `
        INSERT INTO match_sequence_allocations (match_id, last_allocated)
        SELECT match_id, last_seq + 1
        FROM matches WHERE match_id = $1
        ON CONFLICT (match_id) DO UPDATE
        SET last_allocated = GREATEST(
            match_sequence_allocations.last_allocated,
            (SELECT last_seq FROM matches WHERE match_id = $1)
        ) + 1
        RETURNING last_allocated`, matchID).Scan(&seq)
	if err != nil {
		return 0, wrap(err)
	}
	return seq, nil
}

// Observe makes explicit sequence numbers part of the same durable high-water mark.
// In particular, a subsequent automatic sequence cannot reuse a recently
// published explicit number while its Kafka event is still in flight.
func (s *Store) Observe(ctx context.Context, matchID, seq int64) error {
	if seq <= 0 {
		return contracts.ErrUnavailable
	}
	var reserved int64
	err := s.pool.QueryRow(ctx, `
        INSERT INTO match_sequence_allocations (match_id, last_allocated)
        SELECT match_id, GREATEST(last_seq, $2::bigint)
        FROM matches WHERE match_id = $1
        ON CONFLICT (match_id) DO UPDATE
        SET last_allocated = GREATEST(
            match_sequence_allocations.last_allocated,
            EXCLUDED.last_allocated
        )
        RETURNING last_allocated`, matchID, seq).Scan(&reserved)
	return wrap(err)
}
