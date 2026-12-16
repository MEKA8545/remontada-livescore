// Package metrics implements the shared, Redis-backed metrics service
// assigned to Issue #2. All additive counters live in one Redis hash so the
// API process and the Kafka consumer aggregate into the same numbers.
//
// Counter ownership (agreed contract):
//   - events_received  : Kafka consumer, once per consumed event (including duplicates/stale).
//   - events_applied   : Kafka consumer, once per event applied to state.
//   - events_duplicate : Kafka consumer, once per duplicate event_id ignored.
//   - events_stale     : Kafka consumer, once per event ignored for stale seq.
//   - events_rejected  : API ingestion once per validation rejection; consumer once per malformed Kafka input.
//   - requests         : API middleware, once per handled HTTP request.
//
// Derived in Snapshot (never incremented directly):
//   - events_per_sec   : events_received / uptime_sec (0 when uptime is 0).
//   - uptime_sec       : now - first observed metrics timestamp (stored in Redis).
//   - matches          : SCARD of the shared matches:ids set (Issue #4 key), read-only.
package metrics

import (
	"context"
	"fmt"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
)

const (
	countersKey  = "metrics:counters"
	startedAtKey = "metrics:started_at"
	matchIDsKey  = "matches:ids" // owned by Issue #4; we only read SCARD.
)

const (
	CounterEventsReceived  = "events_received"
	CounterEventsApplied   = "events_applied"
	CounterEventsDuplicate = "events_duplicate"
	CounterEventsStale     = "events_stale"
	CounterEventsRejected  = "events_rejected"
	CounterRequests        = "requests"
)

// additiveCounters is the closed set of counters that Add may increment.
// Derived fields (events_per_sec, uptime_sec, matches) are rejected.
var additiveCounters = map[string]struct{}{
	CounterEventsReceived:  {},
	CounterEventsApplied:   {},
	CounterEventsDuplicate: {},
	CounterEventsStale:     {},
	CounterEventsRejected:  {},
	CounterRequests:        {},
}

// Backend is the minimal atomic store used by Service.
// The production implementation is RedisBackend; tests use an in-memory fake.
type Backend interface {
	Incr(ctx context.Context, field string, delta int64) error
	Counters(ctx context.Context) (map[string]int64, error)
	// StartTime returns the first-seen timestamp, setting it to now if absent.
	StartTime(ctx context.Context, now time.Time) (time.Time, error)
	MatchCount(ctx context.Context) (int64, error)
}

// Service implements contracts.Metrics.
type Service struct {
	backend Backend
	now     func() time.Time
}

// compile-time check: Service must satisfy the shared metrics contract.
var _ contracts.Metrics = (*Service)(nil)

// New creates a metrics service over the given backend.
func New(backend Backend) *Service {
	return &Service{backend: backend, now: time.Now}
}

// Add increments a named additive counter atomically.
// Unknown or derived counter names return an error so typos do not silently
// create stray Redis hash fields.
func (s *Service) Add(ctx context.Context, name string, delta int64) error {
	if _, ok := additiveCounters[name]; !ok {
		return fmt.Errorf("metrics: %q is not an additive counter", name)
	}

	if _, err := s.backend.StartTime(ctx, s.now().UTC()); err != nil {
		return fmt.Errorf("metrics start time: %w", err)
	}

	return s.backend.Incr(ctx, name, delta)
}

// Snapshot returns the shared cross-process statistics.
// ADAPT: field names below must match backend/internal/models.StatsResponse.
func (s *Service) Snapshot(ctx context.Context) (models.StatsResponse, error) {
	counters, err := s.backend.Counters(ctx)
	if err != nil {
		return models.StatsResponse{}, fmt.Errorf("metrics snapshot counters: %w", err)
	}

	now := s.now().UTC()
	started, err := s.backend.StartTime(ctx, now)
	if err != nil {
		return models.StatsResponse{}, fmt.Errorf("metrics snapshot start time: %w", err)
	}

	uptime := now.Sub(started).Seconds()
	if uptime < 0 {
		uptime = 0
	}

	matches, err := s.backend.MatchCount(ctx)
	if err != nil {
		return models.StatsResponse{}, fmt.Errorf("metrics snapshot match count: %w", err)
	}

	var perSec float64
	if uptime > 0 {
		perSec = float64(counters[CounterEventsReceived]) / uptime
	}

	return models.StatsResponse{
		EventsReceived:  counters[CounterEventsReceived],
		EventsApplied:   counters[CounterEventsApplied],
		EventsDuplicate: counters[CounterEventsDuplicate],
		EventsStale:     counters[CounterEventsStale],
		EventsRejected:  counters[CounterEventsRejected],
		EventsPerSec:    perSec,
		Requests:        counters[CounterRequests],
		Matches:         matches,
		UptimeSec:       uptime,
	}, nil
}
