package metrics

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// memoryBackend is a concurrency-safe in-memory Backend fake.
type memoryBackend struct {
	mu        sync.Mutex
	counters  map[string]int64
	startedAt time.Time
	matches   int64
	err       error
}

func newMemoryBackend() *memoryBackend {
	return &memoryBackend{counters: map[string]int64{}}
}

func (m *memoryBackend) Incr(ctx context.Context, field string, delta int64) error {
	if m.err != nil {
		return m.err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.counters[field] += delta
	return nil
}

func (m *memoryBackend) Counters(ctx context.Context) (map[string]int64, error) {
	if m.err != nil {
		return nil, m.err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]int64, len(m.counters))
	for k, v := range m.counters {
		out[k] = v
	}
	return out, nil
}

func (m *memoryBackend) StartTime(ctx context.Context, now time.Time) (time.Time, error) {
	if m.err != nil {
		return time.Time{}, m.err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.startedAt.IsZero() {
		m.startedAt = now
	}
	return m.startedAt, nil
}

func (m *memoryBackend) MatchCount(ctx context.Context) (int64, error) {
	if m.err != nil {
		return 0, m.err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.matches, nil
}

func TestAddAndSnapshot(t *testing.T) {
	ctx := context.Background()
	backend := newMemoryBackend()
	backend.matches = 3
	svc := New(backend)

	base := time.Date(2025, 2, 1, 20, 0, 0, 0, time.UTC)
	svc.now = func() time.Time { return base }

	if err := svc.Add(ctx, CounterEventsReceived, 10); err != nil {
		t.Fatalf("add received: %v", err)
	}
	if err := svc.Add(ctx, CounterEventsApplied, 7); err != nil {
		t.Fatalf("add applied: %v", err)
	}
	if err := svc.Add(ctx, CounterRequests, 4); err != nil {
		t.Fatalf("add requests: %v", err)
	}

	svc.now = func() time.Time { return base.Add(5 * time.Second) }

	got, err := svc.Snapshot(ctx)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	if got.EventsReceived != 10 || got.EventsApplied != 7 || got.Requests != 4 || got.Matches != 3 {
		t.Fatalf("unexpected snapshot: %+v", got)
	}
	if got.UptimeSec != 5 {
		t.Fatalf("uptime: want 5, got %v", got.UptimeSec)
	}
	if got.EventsPerSec != 2 {
		t.Fatalf("events_per_sec: want 2, got %v", got.EventsPerSec)
	}
}

func TestSnapshotUptimeZeroDoesNotDivideByZero(t *testing.T) {
	ctx := context.Background()
	backend := newMemoryBackend()
	svc := New(backend)
	base := time.Date(2025, 2, 1, 20, 0, 0, 0, time.UTC)
	svc.now = func() time.Time { return base }

	if err := svc.Add(ctx, CounterEventsReceived, 5); err != nil {
		t.Fatalf("add: %v", err)
	}

	got, err := svc.Snapshot(ctx)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if got.EventsPerSec != 0 {
		t.Fatalf("events_per_sec with zero uptime: want 0, got %v", got.EventsPerSec)
	}
}

func TestAddRejectsUnknownAndDerivedCounters(t *testing.T) {
	svc := New(newMemoryBackend())
	ctx := context.Background()
	for _, name := range []string{"matches", "events_per_sec", "uptime_sec", "bogus"} {
		if err := svc.Add(ctx, name, 1); err == nil {
			t.Fatalf("expected error adding %q", name)
		}
	}
}

func TestConcurrentIncrements(t *testing.T) {
	ctx := context.Background()
	backend := newMemoryBackend()
	svc := New(backend)

	const goroutines = 50
	const perGoroutine = 200

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < perGoroutine; j++ {
				if err := svc.Add(ctx, CounterEventsReceived, 1); err != nil {
					t.Errorf("add: %v", err)
				}
			}
		}()
	}
	wg.Wait()

	got, err := svc.Snapshot(ctx)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	want := int64(goroutines * perGoroutine)
	if got.EventsReceived != want {
		t.Fatalf("events_received: want %d, got %d", want, got.EventsReceived)
	}
}

func TestSnapshotBackendError(t *testing.T) {
	backend := newMemoryBackend()
	backend.err = errors.New("redis down")
	svc := New(backend)
	if _, err := svc.Snapshot(context.Background()); err == nil {
		t.Fatal("expected error from snapshot when backend fails")
	}
}

func TestMiddlewareIncrementsRequests(t *testing.T) {
	backend := newMemoryBackend()
	svc := New(backend)

	called := false
	h := Middleware(svc, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	}))

	for i := 0; i < 3; i++ {
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/matches", nil)
		h.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK {
			t.Fatalf("status: got %d", rr.Code)
		}
	}
	if !called {
		t.Fatal("next handler was not called")
	}

	got, err := svc.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if got.Requests != 3 {
		t.Fatalf("requests: want 3, got %d", got.Requests)
	}
}

func TestMiddlewareNilMetricsPassesThrough(t *testing.T) {
	h := Middleware(nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/", nil))
	if rr.Code != http.StatusNoContent {
		t.Fatalf("status: got %d", rr.Code)
	}
}