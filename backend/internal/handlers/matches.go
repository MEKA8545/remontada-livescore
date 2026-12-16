package handlers

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/cache"
	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	"github.com/MEKA8545/remontada-livescore/backend/internal/server"
)

// CreateMatch handles POST /api/v1/matches.
//
// Order of operations:
//  1. Decode and validate.
//  2. Persist durably via MatchRepository.CreateMatch.
//  3. Best-effort warm-up via MatchCache.RestoreMatch.
//     If Redis is unavailable we still return 201: the durable write has
//     succeeded and the client must not retry (a retry would hit 409).
//     Subsequent reads fall back to PostgreSQL and repopulate Redis.
func (h *Handlers) CreateMatch(w http.ResponseWriter, r *http.Request) {
	var req models.CreateMatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		server.WriteError(w, http.StatusBadRequest, "INVALID_JSON", "invalid JSON body")
		return
	}

	if err := validateCreateMatch(req); err != nil {
		server.WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", err.Error())
		return
	}

	state := models.MatchState{
		MatchView: models.MatchView{
			ScoreView: models.ScoreView{
				MatchID:  req.MatchID,
				HomeTeam: req.HomeTeam,
				AwayTeam: req.AwayTeam,
				Score:    "0-0",
				Minute:   0,
				Status:   models.Scheduled,
			},
			StartTime: req.StartTime,
			Cards:     models.Cards{},
			UpdatedAt: time.Now().UTC().Format(time.RFC3339),
		},
	}

	if err := h.deps.Repository.CreateMatch(r.Context(), state); err != nil {
		switch {
		case errors.Is(err, contracts.ErrAlreadyExists):
			server.WriteError(w, http.StatusConflict, "MATCH_ALREADY_EXISTS", "match already exists")
		case errors.Is(err, contracts.ErrUnavailable):
			server.WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "dependency unavailable")
		default:
			server.WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "failed to create match")
		}
		return
	}

	// Best-effort; ignore error.
	_ = h.deps.Cache.RestoreMatch(r.Context(), state)

	server.WriteJSON(w, http.StatusCreated, models.CreateMatchResponse{
		Status:  "created",
		MatchID: req.MatchID,
	})
}

// ListMatches handles GET /api/v1/matches.
//
// Redis-first, but an empty cache result is treated as a miss so a partially
// rebuilt index never hides durable matches. If the cache errors we fall back
// to PostgreSQL. If both fail we return 503.
func (h *Handlers) ListMatches(w http.ResponseWriter, r *http.Request) {
	q, err := parseListQuery(r)
	if err != nil {
		server.WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", err.Error())
		return
	}

	if matches, total, err := h.deps.Cache.ListMatches(r.Context(), q); err == nil && len(matches) > 0 {
		if matches == nil {
			matches = []models.MatchView{}
		}
		server.WriteJSON(w, http.StatusOK, models.MatchListResponse{
			Total:   total,
			Limit:   q.Limit,
			Offset:  q.Offset,
			Matches: matches,
		})
		return
	}

	matches, total, err := h.deps.Repository.ListMatches(r.Context(), q)
	if err != nil {
		if errors.Is(err, contracts.ErrUnavailable) {
			server.WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "dependency unavailable")
		} else {
			server.WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "failed to list matches")
		}
		return
	}
	if matches == nil {
		matches = []models.MatchView{}
	}

	server.WriteJSON(w, http.StatusOK, models.MatchListResponse{
		Total:   total,
		Limit:   q.Limit,
		Offset:  q.Offset,
		Matches: matches,
	})
}

// GetMatch handles GET /api/v1/matches/{match_id}.
//
// Redis-first, PostgreSQL fallback with best-effort cache repopulation.
// We return state.MatchView (not state) so internal sequence counters are
// never exposed on the wire.
func (h *Handlers) GetMatch(w http.ResponseWriter, r *http.Request) {
	matchID, err := parseMatchID(r.PathValue("match_id"))
	if err != nil {
		server.WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", err.Error())
		return
	}

	state, cacheErr := h.deps.Cache.GetMatch(r.Context(), matchID)
	if cacheErr == nil {
		server.WriteJSON(w, http.StatusOK, state.MatchView)
		return
	}

	// Production recovery must include the durable timeline, not only a snapshot.
	// Keep the narrow interface fallback for implementations without recovery support.
	if loader, ok := h.deps.Repository.(cache.RecoveryLoader); ok {
		if restorer, ok := h.deps.Cache.(fullRestorer); ok {
			recovery, err := loader.LoadMatchRecovery(r.Context(), matchID)
			if err != nil {
				if errors.Is(err, contracts.ErrNotFound) {
					server.WriteError(w, http.StatusNotFound, "MATCH_NOT_FOUND", "match not found")
				} else {
					server.WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "match recovery unavailable")
				}
				return
			}
			state, err := cache.RecoveredState(recovery)
			if err != nil {
				server.WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "match recovery unavailable")
				return
			}
			if errors.Is(cacheErr, contracts.ErrNotFound) {
				if err := restorer.RestoreWithEvents(r.Context(), recovery); err == nil {
					if fresh, err := h.deps.Cache.GetMatch(r.Context(), matchID); err == nil {
						state = fresh
					}
				}
			}
			server.WriteJSON(w, http.StatusOK, state.MatchView)
			return
		}
	}

	state, repoErr := h.deps.Repository.GetMatch(r.Context(), matchID)
	if repoErr != nil {
		if errors.Is(repoErr, contracts.ErrNotFound) {
			server.WriteError(w, http.StatusNotFound, "MATCH_NOT_FOUND", "match not found")
			return
		}
		server.WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "dependency unavailable")
		return
	}

	_ = h.deps.Cache.RestoreMatch(r.Context(), state)

	server.WriteJSON(w, http.StatusOK, state.MatchView)
}
