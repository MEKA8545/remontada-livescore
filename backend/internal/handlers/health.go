package handlers

import (
	"net/http"
	"time"
)

// GET /api/v1/health
func (h *Handler) HealthCheck(w http.ResponseWriter, r *http.Request) {
	// You should check if DB, Kafka, and Redis are alive.
	// For now, let's assume they are working.

	// Example of a failed health check:
	// if err := h.cache.Ping(r.Context()); err != nil {
	// 	respondWithError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "redis down")
	// 	return
	// }

	respondWithJSON(w, http.StatusOK, map[string]string{
		"status": "ok",
		"time":   time.Now().UTC().Format(time.RFC3339),
	})
}
