package handlers

import (
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"
)

// GET /api/v1/matches/{match_id}/events?after_seq=0&limit=100
func (h *Handler) GetMatchEvents(w http.ResponseWriter, r *http.Request) {
	matchID, _ := strconv.ParseInt(chi.URLParam(r, "match_id"), 10, 64)

	// Parse query params
	afterSeq, _ := strconv.ParseInt(r.URL.Query().Get("after_seq"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit == 0 {
		limit = 100
	}

	events, err := h.repo.GetEvents(r.Context(), matchID, afterSeq, limit)
	if err != nil {
		respondWithError(w, http.StatusNotFound, "MATCH_NOT_FOUND", "match not found")
		return
	}

	// Ensure events is [] not null
	if events == nil {
		events = []Event{}
	}

	respondWithJSON(w, http.StatusOK, map[string]interface{}{
		"match_id": matchID,
		"events":   events,
	})
}
