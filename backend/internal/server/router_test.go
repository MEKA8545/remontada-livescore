package server

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestScaffoldRoutes(t *testing.T) {
	r := NewRouter(Handlers{})
	for _, tc := range []struct{ method, path string }{
		{"POST", "/api/v1/matches"},
		{"GET", "/api/v1/matches"},
		{"GET", "/api/v1/matches/1001"},
		{"GET", "/api/v1/matches/1001/score"},
		{"GET", "/api/v1/matches/1001/events"},
		{"POST", "/api/v1/events"},
		{"POST", "/api/v1/events/batch"},
		{"GET", "/api/v1/health"},
		{"GET", "/api/v1/stats"},
	} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != http.StatusNotImplemented {
			t.Errorf("%s %s: got %d, want 501", tc.method, tc.path, w.Code)
		}
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest("GET", "/unknown", nil))
	if w.Code != http.StatusNotFound {
		t.Errorf("unknown route: got %d, want 404", w.Code)
	}
}

func TestHandlerInjection(t *testing.T) {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		WriteJSON(w, http.StatusOK, map[string]string{"id": r.PathValue("match_id")})
	})
	w := httptest.NewRecorder()
	NewRouter(Handlers{GetScore: h}).ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/matches/42/score", nil))
	if w.Code != 200 || w.Body.String() != "{\"id\":\"42\"}\n" {
		t.Fatalf("injected handler: %d %s", w.Code, w.Body.String())
	}
}
