// Package contracts defines proposed integration seams. Owners should review
// these signatures together; the HTTP wire contract must remain unchanged.
package contracts

import (
	"context"
	"errors"

	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
)

var (
	ErrNotFound = errors.New("match not found")
	ErrAlreadyExists = errors.New("match already exists")
	ErrUnavailable = errors.New("dependency unavailable")
)

type MatchRepository interface {
	CreateMatch(context.Context, models.MatchState) error
	GetMatch(context.Context, int64) (models.MatchState, error)
	ListMatches(context.Context, models.MatchQuery) ([]models.MatchView, int, error)
	MatchExists(context.Context, int64) (bool, error)
}

type MatchCache interface {
	GetMatch(context.Context, int64) (models.MatchState, error)
	// RestoreMatch must not overwrite newer cached state during a race.
	RestoreMatch(context.Context, models.MatchState) error
	MatchExists(context.Context, int64) (bool, error)
	ListMatches(context.Context, models.MatchQuery) ([]models.MatchView, int, error)
}

type TimelineReader interface {
	ListEvents(ctx context.Context, matchID int64, afterSeq int64, limit int) ([]models.TimelineEvent, error)
}

type EventPublisher interface {
	// Return only after broker acknowledgement or an error. Each result
	// corresponds to an input event; a nil error means published.
	PublishBatch(context.Context, []models.Event) []error
}

type EventProcessor interface {
	Apply(context.Context, models.NormalizedEvent) (models.ApplyResult, error)
}

type EventRepository interface {
	// Idempotent durable insert; SCORE_UPDATE is excluded.
	SaveEvent(context.Context, models.NormalizedEvent) error
	// Prevent older snapshots from replacing newer state.
	SaveSnapshot(context.Context, models.MatchState) error
}

type HealthChecker interface {
	Ping(context.Context) error
}

// Implement cross-process counters (e.g. Redis) so API and worker agree.
// Increment once per applicable processing stage; document counter semantics.
type Metrics interface {
	Add(ctx context.Context, counter string, delta int64) error
	Snapshot(context.Context) (models.StatsResponse, error)
}
