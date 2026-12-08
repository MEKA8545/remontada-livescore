func (h *Handler) GetStats(w http.ResponseWriter, r *http.Request) {
	// MUST pull from Redis (Shared), NOT process memory
	stats, err := h.cache.GetStats(r.Context())
	if err != nil {
		// Coordinate fallback with C/D if Redis is down
		respondWithError(w, http.StatusServiceUnavailable, "Metrics temporarily unavailable")
		return
	}

	respondWithJSON(w, http.StatusOK, stats)
}