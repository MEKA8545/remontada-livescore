package metrics

import (
	"net/http"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
)

// Middleware wraps an http.Handler and increments the shared "requests"
// counter once per request. Wiring is done at the composition root
// (cmd/api/main.go) around server.NewRouter(...).
func Middleware(m contracts.Metrics, next http.Handler) http.Handler {
	if m == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = m.Add(r.Context(), CounterRequests, 1)
		next.ServeHTTP(w, r)
	})
}