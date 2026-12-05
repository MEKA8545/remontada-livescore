package server

import "net/http"

// Each module supplies its handlers at the composition root. Nil handlers
// are explicit development stubs, never a successful fake API response.
type Handlers struct {
	CreateMatch http.Handler
	ListMatches http.Handler
	GetMatch http.Handler
	GetScore http.Handler
	GetTimeline http.Handler
	IngestEvent http.Handler
	IngestBatch http.Handler
	Health http.Handler
	Stats http.Handler
}

func NewRouter(h Handlers) *http.ServeMux {
	mux := http.NewServeMux()
	register := func(pattern string, handler http.Handler) {
		if handler == nil {
			handler = http.HandlerFunc(notImplemented)
		}
		mux.Handle(pattern, handler)
	}
	register("POST /api/v1/matches", h.CreateMatch)
	register("GET /api/v1/matches", h.ListMatches)
	register("GET /api/v1/matches/{match_id}", h.GetMatch)
	register("GET /api/v1/matches/{match_id}/score", h.GetScore)
	register("GET /api/v1/matches/{match_id}/events", h.GetTimeline)
	register("POST /api/v1/events", h.IngestEvent)
	register("POST /api/v1/events/batch", h.IngestBatch)
	register("GET /api/v1/health", h.Health)
	register("GET /api/v1/stats", h.Stats)
	return mux
}

func notImplemented(w http.ResponseWriter, r *http.Request) {
	WriteError(w, http.StatusNotImplemented, "NOT_IMPLEMENTED", "development scaffold; endpoint not implemented")
}
