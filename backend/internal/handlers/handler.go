package handlers

import "github.com/MEKA8545/remontada-livescore/backend/internal/contracts"

// Dependencies are the shared contracts the Issue #2 handlers need.
// All fields are interfaces so tests inject fakes and the composition root
// injects the real PostgreSQL, Redis, and metrics implementations.
type Dependencies struct {
	Repository contracts.MatchRepository
	Cache      contracts.MatchCache
	Timeline   contracts.TimelineReader
	Metrics    contracts.Metrics
}

// Handlers owns the Issue #2 HTTP handlers. Fields stay unexported so callers
// must use New.
type Handlers struct {
	deps Dependencies
}

func New(deps Dependencies) *Handlers {
	return &Handlers{deps: deps}
}