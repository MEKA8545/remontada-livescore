package handlers

import (
	"net/http"

	"github.com/MEKA8545/remontada-livescore/backend/internal/server"
)

// GetStats handles GET /api/v1/stats.
//
// Pulls the shared cross-process counters from contracts.Metrics. It never
// computes values locally; the metrics service derives events_per_sec,
// uptime_sec and matches and exposes them through Snapshot.
func (h *Handlers) GetStats(w http.ResponseWriter, r *http.Request) {
	if h.deps.Metrics == nil {
		server.WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "metrics unavailable")
		return
	}

	stats, err := h.deps.Metrics.Snapshot(r.Context())
	if err != nil {
		server.WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "metrics unavailable")
		return
	}

	server.WriteJSON(w, http.StatusOK, stats)
}