package handlers

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
)

type fakeMetrics struct {
	snapshot models.StatsResponse
	err      error
}

func (f *fakeMetrics) Add(_ context.Context, _ string, _ int64) error { return nil }

func (f *fakeMetrics) Snapshot(_ context.Context) (models.StatsResponse, error) {
	if f.err != nil {
		return models.StatsResponse{}, f.err
	}
	return f.snapshot, nil
}

func TestGetStatsReturnsSnapshot(t *testing.T) {
	fm := &fakeMetrics{snapshot: models.StatsResponse{
		EventsReceived:  100,
		EventsApplied:   90,
		EventsDuplicate: 2,
		EventsStale:     8,
		EventsRejected:  1,
		EventsPerSec:    10.5,
		Requests:        12,
		Matches:         3,
		UptimeSec:       20.0,
	}}
	h := New(Dependencies{Metrics: fm})

	req := httptest.NewRequest("GET", "/api/v1/stats", nil)
	w := httptest.NewRecorder()
	h.GetStats(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("got %d", w.Code)
	}
	var resp models.StatsResponse
	decodeTestJSON(t, w.Body.Bytes(), &resp)
	if resp != fm.snapshot {
		t.Fatalf("snapshot mismatch: got %+v, want %+v", resp, fm.snapshot)
	}
}

func TestGetStatsMetricsUnavailableReturns503(t *testing.T) {
	h := New(Dependencies{Metrics: &fakeMetrics{err: errors.New("redis down")}})
	req := httptest.NewRequest("GET", "/api/v1/stats", nil)
	w := httptest.NewRecorder()
	h.GetStats(w, req)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("got %d, want 503", w.Code)
	}
}

func TestGetStatsNilMetricsReturns503(t *testing.T) {
	h := New(Dependencies{})
	req := httptest.NewRequest("GET", "/api/v1/stats", nil)
	w := httptest.NewRecorder()
	h.GetStats(w, req)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("got %d, want 503", w.Code)
	}
}
