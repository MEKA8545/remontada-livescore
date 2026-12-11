package handlers

import "net/http"

// GET /api/v1/stats
func (h *Handler) GetStats(w http.ResponseWriter, r *http.Request) {
	// Pull shared stats from Redis
	stats, err := h.cache.GetStats(r.Context())
	if err != nil {
		respondWithError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "redis unreachable")
		return
	}

	// The stats object must match the spec exactly:
	// events_received, events_applied, events_duplicate, events_stale,
	// events_rejected, events_per_sec, requests, matches, uptime_sec
	respondWithJSON(w, http.StatusOK, stats)
}
