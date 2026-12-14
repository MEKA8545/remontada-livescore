package handlers

import "github.com/MEKA8545/remontada-livescore/backend/internal/contracts"

// Dependencies contains the shared contracts needed by the Issue #2 handlers.
// Tests can inject fakes; the composition root injects real PostgreSQL,
// Redis, timeline, and metrics implementations.
type Dependencies struct {
	Repository contracts.MatchRepository
	Cache      contracts.MatchCache
	Timeline   contracts.TimelineReader
	Metrics    contracts.Metrics
}

// Handlers owns the HTTP handlers assigned to Issue #2.
// Fields stay unexported so callers must use New.
type Handlers struct {
	deps Dependencies
}

// New creates the Issue #2 handler set.
func New(deps Dependencies) *Handlers {
	return &Handlers{deps: deps}
}
