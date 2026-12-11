package handlers

import (
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"
)

// POST /api/v1/matches
func (h *Handler) CreateMatch(w http.ResponseWriter, r *http.Request) {
	var req struct {
		MatchID   int64  `json:"match_id"`
		HomeTeam  string `json:"home_team"`
		AwayTeam  string `json:"away_team"`
		StartTime string `json:"start_time"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		respondWithError(w, http.StatusBadRequest, "INVALID_JSON", "malformed request")
		return
	}

	// Validate required fields...
	if req.MatchID == 0 || req.HomeTeam == "" || req.AwayTeam == "" {
		respondWithError(w, http.StatusBadRequest, "VALIDATION_ERROR", "missing required fields")
		return
	}

	// Call repository (Mock for now)
	err := h.repo.CreateMatch(r.Context(), req.MatchID, req.HomeTeam, req.AwayTeam, req.StartTime)
	if err != nil {
		if err.Error() == "exists" { // Replace with your actual error check
			respondWithError(w, http.StatusConflict, "MATCH_ALREADY_EXISTS", "match already exists")
			return
		}
		respondWithError(w, http.StatusInternalServerError, "UNAVAILABLE", "database error")
		return
	}

	respondWithJSON(w, http.StatusCreated, map[string]interface{}{
		"status":   "created",
		"match_id": req.MatchID,
	})
}

// GET /api/v1/matches?status=live&limit=50&offset=0
func (h *Handler) ListMatches(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))

	if limit == 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}

	// Query DB
	matches, total, err := h.repo.ListMatches(r.Context(), status, limit, offset)
	if err != nil {
		respondWithError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "db unreachable")
		return
	}

	respondWithJSON(w, http.StatusOK, map[string]interface{}{
		"total":   total,
		"limit":   limit,
		"offset":  offset,
		"matches": matches, // Make sure matches is an empty slice [] not null if empty
	})
}

// GET /api/v1/matches/{match_id}
func (h *Handler) GetMatch(w http.ResponseWriter, r *http.Request) {
	matchID, _ := strconv.ParseInt(chi.URLParam(r, "match_id"), 10, 64)

	match, err := h.repo.GetMatch(r.Context(), matchID)
	if err != nil {
		respondWithError(w, http.StatusNotFound, "MATCH_NOT_FOUND", "match not found")
		return
	}
	respondWithJSON(w, http.StatusOK, match) // Ensure this returns MatchView with cards
}

// GET /api/v1/matches/{match_id}/score (HOT PATH)
func (h *Handler) GetLiveScore(w http.ResponseWriter, r *http.Request) {
	matchID, _ := strconv.ParseInt(chi.URLParam(r, "match_id"), 10, 64)

	// 1. Try Redis first
	score, err := h.cache.GetScore(r.Context(), matchID)
	if err == nil && score != nil {
		respondWithJSON(w, http.StatusOK, score) // Return ScoreView
		return
	}

	// 2. Fallback to DB
	score, err = h.repo.GetScore(r.Context(), matchID)
	if err != nil {
		respondWithError(w, http.StatusNotFound, "MATCH_NOT_FOUND", "match not found")
		return
	}

	// 3. Repopulate Redis (fire and forget)
	_ = h.cache.SetScore(r.Context(), matchID, score)

	respondWithJSON(w, http.StatusOK, score)
}
