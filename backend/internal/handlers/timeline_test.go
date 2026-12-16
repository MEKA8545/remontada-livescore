package handlers

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
)

type fakeTimeline struct {
	events       map[int64][]models.TimelineEvent
	err          error
	calls        int
	lastAfterSeq int64
	lastLimit    int
}

func (f *fakeTimeline) ListEvents(_ context.Context, matchID, afterSeq int64, limit int) ([]models.TimelineEvent, error) {
	f.calls++
	f.lastAfterSeq = afterSeq
	f.lastLimit = limit
	if f.err != nil {
		return nil, f.err
	}
	var out []models.TimelineEvent
	for _, e := range f.events[matchID] {
		if e.Seq > afterSeq {
			out = append(out, e)
		}
	}
	if limit > 0 && limit < len(out) {
		out = out[:limit]
	}
	return out, nil
}

func newTimelineTestHandlers() (*Handlers, *fakeRepo, *fakeCache, *fakeTimeline) {
	repo := newFakeRepo()
	cache := newFakeCache()
	tl := &fakeTimeline{events: map[int64][]models.TimelineEvent{}}
	h := New(Dependencies{Repository: repo, Cache: cache, Timeline: tl})
	return h, repo, cache, tl
}

func seedMatch(repo *fakeRepo, cache *fakeCache, id int64) {
	state := models.MatchState{
		MatchView: models.MatchView{ScoreView: models.ScoreView{MatchID: id}},
	}
	_ = repo.CreateMatch(context.Background(), state)
	_ = cache.RestoreMatch(context.Background(), state)
}

func TestTimelineExistingMatchEmptyReturns200EmptyArray(t *testing.T) {
	h, repo, cache, _ := newTimelineTestHandlers()
	seedMatch(repo, cache, 1001)

	req := httptest.NewRequest("GET", "/api/v1/matches/1001/events", nil)
	req.SetPathValue("match_id", "1001")
	w := httptest.NewRecorder()
	h.GetTimeline(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("got %d, want 200", w.Code)
	}
	var resp models.TimelineResponse
	decodeTestJSON(t, w.Body.Bytes(), &resp)
	if resp.MatchID != 1001 || resp.Events == nil || len(resp.Events) != 0 {
		t.Fatalf("unexpected body: %+v", resp)
	}
}

func TestTimelineOrdersBySeqAndExcludesScoreUpdate(t *testing.T) {
	h, repo, cache, tl := newTimelineTestHandlers()
	seedMatch(repo, cache, 1001)

	tl.events[1001] = []models.TimelineEvent{
		{EventID: "e3", Seq: 3, Type: models.YellowCard, Minute: 30, Score: "0-0"},
		{EventID: "e1", Seq: 1, Type: models.Kickoff, Minute: 0, Score: "0-0"},
		{EventID: "e-snap", Seq: 2, Type: models.ScoreUpdate, Minute: 5, Score: "0-0"},
		{EventID: "e2", Seq: 2, Type: models.Goal, Minute: 12, Score: "1-0"},
	}

	req := httptest.NewRequest("GET", "/api/v1/matches/1001/events", nil)
	req.SetPathValue("match_id", "1001")
	w := httptest.NewRecorder()
	h.GetTimeline(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("got %d", w.Code)
	}
	var resp models.TimelineResponse
	decodeTestJSON(t, w.Body.Bytes(), &resp)
	if len(resp.Events) != 3 {
		t.Fatalf("expected 3 events (SCORE_UPDATE stripped), got %d: %+v", len(resp.Events), resp.Events)
	}
	for i := 1; i < len(resp.Events); i++ {
		if resp.Events[i].Seq < resp.Events[i-1].Seq {
			t.Fatalf("events not sorted by seq: %+v", resp.Events)
		}
	}
	for _, e := range resp.Events {
		if e.Type == models.ScoreUpdate {
			t.Fatalf("SCORE_UPDATE should not be present: %+v", e)
		}
	}
}

func TestTimelineUnknownMatchReturns404(t *testing.T) {
	h, _, _, _ := newTimelineTestHandlers()
	req := httptest.NewRequest("GET", "/api/v1/matches/9999/events", nil)
	req.SetPathValue("match_id", "9999")
	w := httptest.NewRecorder()
	h.GetTimeline(w, req)

	if w.Code != http.StatusNotFound {
		t.Fatalf("got %d, want 404", w.Code)
	}
	var er models.ErrorResponse
	decodeTestJSON(t, w.Body.Bytes(), &er)
	if er.Code != "MATCH_NOT_FOUND" {
		t.Fatalf("code: got %q", er.Code)
	}
}

func TestTimelineAfterSeqCursor(t *testing.T) {
	h, repo, cache, tl := newTimelineTestHandlers()
	seedMatch(repo, cache, 1001)
	tl.events[1001] = []models.TimelineEvent{
		{EventID: "e1", Seq: 1, Type: models.Kickoff, Minute: 0, Score: "0-0"},
		{EventID: "e2", Seq: 2, Type: models.Goal, Minute: 12, Score: "1-0"},
		{EventID: "e3", Seq: 3, Type: models.Goal, Minute: 40, Score: "2-0"},
	}

	req := httptest.NewRequest("GET", "/api/v1/matches/1001/events?after_seq=1", nil)
	req.SetPathValue("match_id", "1001")
	w := httptest.NewRecorder()
	h.GetTimeline(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("got %d", w.Code)
	}
	var resp models.TimelineResponse
	decodeTestJSON(t, w.Body.Bytes(), &resp)
	if len(resp.Events) != 2 {
		t.Fatalf("expected 2 events after seq 1, got %d", len(resp.Events))
	}
	if tl.lastAfterSeq != 1 {
		t.Fatalf("timeline reader did not receive after_seq=1, got %d", tl.lastAfterSeq)
	}
}

func TestTimelineRejectsInvalidQuery(t *testing.T) {
	for _, path := range []string{
		"/api/v1/matches/1001/events?after_seq=-1",
		"/api/v1/matches/1001/events?limit=0",
		"/api/v1/matches/1001/events?limit=501",
		"/api/v1/matches/1001/events?after_seq=abc",
	} {
		t.Run(path, func(t *testing.T) {
			h, repo, cache, _ := newTimelineTestHandlers()
			seedMatch(repo, cache, 1001)
			req := httptest.NewRequest("GET", path, nil)
			req.SetPathValue("match_id", "1001")
			w := httptest.NewRecorder()
			h.GetTimeline(w, req)
			if w.Code != http.StatusBadRequest {
				t.Fatalf("got %d, want 400", w.Code)
			}
		})
	}
}

func TestTimelineReaderUnavailableReturns503(t *testing.T) {
	h, repo, cache, tl := newTimelineTestHandlers()
	seedMatch(repo, cache, 1001)
	tl.err = errors.New("redis+db down")

	req := httptest.NewRequest("GET", "/api/v1/matches/1001/events", nil)
	req.SetPathValue("match_id", "1001")
	w := httptest.NewRecorder()
	h.GetTimeline(w, req)

	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("got %d, want 503", w.Code)
	}
}

func TestTimelineExistenceCacheUnavailableFallsBackToRepo(t *testing.T) {
	h, repo, cache, _ := newTimelineTestHandlers()
	seedMatch(repo, cache, 1001)
	cache.existsErr = contracts.ErrUnavailable

	req := httptest.NewRequest("GET", "/api/v1/matches/1001/events", nil)
	req.SetPathValue("match_id", "1001")
	w := httptest.NewRecorder()
	h.GetTimeline(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("got %d, want 200", w.Code)
	}
}
