package handlers

import (
	"errors"
	"net/http"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	"github.com/MEKA8545/remontada-livescore/backend/internal/server"
)

// GetTimeline handles GET /api/v1/matches/{match_id}/events.
//
// The injected contracts.TimelineReader is expected to be a cache-first
// composite with PostgreSQL fallback (wired in main.go once Issue #4/#5 land).
// The handler itself enforces existence (to distinguish 404 from an empty 200),
// validates cursor pagination, strips SCORE_UPDATE, and orders by seq.
func (h *Handlers) GetTimeline(w http.ResponseWriter, r *http.Request) {
	matchID, err := parseMatchID(r.PathValue("match_id"))
	if err != nil {
		server.WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", err.Error())
		return
	}

	afterSeq, limit, err := parseTimelineQuery(r)
	if err != nil {
		server.WriteError(w, http.StatusBadRequest, "VALIDATION_ERROR", err.Error())
		return
	}

	exists, err := h.matchExists(r.Context(), matchID)
	if err != nil {
		server.WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "dependency unavailable")
		return
	}
	if !exists {
		server.WriteError(w, http.StatusNotFound, "MATCH_NOT_FOUND", "match not found")
		return
	}

	events, err := h.deps.Timeline.ListEvents(r.Context(), matchID, afterSeq, limit)
	if err != nil {
		if errors.Is(err, contracts.ErrNotFound) {
			server.WriteError(w, http.StatusNotFound, "MATCH_NOT_FOUND", "match not found")
			return
		}
		server.WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "dependency unavailable")
		return
	}

	events = sanitizeTimeline(events)

	server.WriteJSON(w, http.StatusOK, models.TimelineResponse{
		MatchID: matchID,
		Events:  events,
	})
}