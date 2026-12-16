package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
)

// --- test doubles ---

type fakeRepo struct {
	mu        sync.Mutex
	matches   map[int64]models.MatchState
	createErr error
	getErr    error
	listErr   error
	existsErr error
	listQuery *models.MatchQuery
}

func newFakeRepo() *fakeRepo {
	return &fakeRepo{matches: map[int64]models.MatchState{}}
}

func (f *fakeRepo) CreateMatch(_ context.Context, s models.MatchState) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createErr != nil {
		return f.createErr
	}
	if _, ok := f.matches[s.MatchID]; ok {
		return contracts.ErrAlreadyExists
	}
	f.matches[s.MatchID] = s
	return nil
}

func (f *fakeRepo) GetMatch(_ context.Context, id int64) (models.MatchState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return models.MatchState{}, f.getErr
	}
	s, ok := f.matches[id]
	if !ok {
		return models.MatchState{}, contracts.ErrNotFound
	}
	return s, nil
}

func (f *fakeRepo) ListMatches(_ context.Context, q models.MatchQuery) ([]models.MatchView, int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listQuery = &q
	if f.listErr != nil {
		return nil, 0, f.listErr
	}
	var out []models.MatchView
	for _, s := range f.matches {
		out = append(out, s.MatchView)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].MatchID < out[j].MatchID })
	total := len(out)
	if q.Offset >= len(out) {
		return []models.MatchView{}, total, nil
	}
	out = out[q.Offset:]
	if q.Limit > 0 && q.Limit < len(out) {
		out = out[:q.Limit]
	}
	return out, total, nil
}

func (f *fakeRepo) MatchExists(_ context.Context, id int64) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.existsErr != nil {
		return false, f.existsErr
	}
	_, ok := f.matches[id]
	return ok, nil
}

type fakeCache struct {
	mu           sync.Mutex
	matches      map[int64]models.MatchState
	getErr       error
	restoreErr   error
	existsErr    error
	listResult   []models.MatchView
	listTotal    int
	listErr      error
	restoreCalls int
}

func newFakeCache() *fakeCache {
	return &fakeCache{matches: map[int64]models.MatchState{}}
}

func (c *fakeCache) GetMatch(_ context.Context, id int64) (models.MatchState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.getErr != nil {
		return models.MatchState{}, c.getErr
	}
	s, ok := c.matches[id]
	if !ok {
		return models.MatchState{}, contracts.ErrNotFound
	}
	return s, nil
}

func (c *fakeCache) RestoreMatch(_ context.Context, s models.MatchState) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.restoreCalls++
	if c.restoreErr != nil {
		return c.restoreErr
	}
	c.matches[s.MatchID] = s
	return nil
}

func (c *fakeCache) MatchExists(_ context.Context, id int64) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.existsErr != nil {
		return false, c.existsErr
	}
	_, ok := c.matches[id]
	return ok, nil
}

func (c *fakeCache) ListMatches(_ context.Context, _ models.MatchQuery) ([]models.MatchView, int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.listErr != nil {
		return nil, 0, c.listErr
	}
	return c.listResult, c.listTotal, nil
}

func newTestHandlers() (*Handlers, *fakeRepo, *fakeCache) {
	repo := newFakeRepo()
	cache := newFakeCache()
	h := New(Dependencies{Repository: repo, Cache: cache})
	return h, repo, cache
}

func decodeTestJSON(t *testing.T, body []byte, v any) {
	t.Helper()
	if err := json.Unmarshal(body, v); err != nil {
		t.Fatalf("unmarshal %q: %v", string(body), err)
	}
}

// --- CreateMatch tests ---

func TestCreateMatchValid(t *testing.T) {
	h, _, cache := newTestHandlers()

	body := `{"match_id":1001,"home_team":"Barcelona","away_team":"Real Madrid","start_time":"2025-02-01T20:00:00"}`
	req := httptest.NewRequest("POST", "/api/v1/matches", strings.NewReader(body))
	w := httptest.NewRecorder()
	h.CreateMatch(w, req)

	if w.Code != http.StatusCreated {
		t.Fatalf("status: got %d, want 201, body=%s", w.Code, w.Body.String())
	}

	var resp models.CreateMatchResponse
	decodeTestJSON(t, w.Body.Bytes(), &resp)
	if resp.Status != "created" || resp.MatchID != 1001 {
		t.Fatalf("unexpected body: %+v", resp)
	}
	if cache.restoreCalls != 1 {
		t.Fatalf("expected best-effort cache warm-up, got %d calls", cache.restoreCalls)
	}
}

func TestCreateMatchDuplicateReturns409(t *testing.T) {
	h, _, _ := newTestHandlers()

	body := `{"match_id":1001,"home_team":"Barcelona","away_team":"Real Madrid","start_time":"2025-02-01T20:00:00"}`
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest("POST", "/api/v1/matches", strings.NewReader(body))
		w := httptest.NewRecorder()
		h.CreateMatch(w, req)
		if i == 0 && w.Code != http.StatusCreated {
			t.Fatalf("first create: got %d", w.Code)
		}
		if i == 1 {
			if w.Code != http.StatusConflict {
				t.Fatalf("duplicate: got %d, want 409", w.Code)
			}
			var er models.ErrorResponse
			decodeTestJSON(t, w.Body.Bytes(), &er)
			if er.Code != "MATCH_ALREADY_EXISTS" {
				t.Fatalf("code: got %q", er.Code)
			}
		}
	}
}

func TestCreateMatchInvalidJSON(t *testing.T) {
	h, _, _ := newTestHandlers()
	req := httptest.NewRequest("POST", "/api/v1/matches", strings.NewReader("{bad json"))
	w := httptest.NewRecorder()
	h.CreateMatch(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("got %d, want 400", w.Code)
	}
	var er models.ErrorResponse
	decodeTestJSON(t, w.Body.Bytes(), &er)
	if er.Code != "INVALID_JSON" {
		t.Fatalf("code: got %q", er.Code)
	}
}

func TestCreateMatchValidationErrors(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"missing match_id", `{"home_team":"A","away_team":"B","start_time":"2025-02-01T20:00:00"}`},
		{"negative match_id", `{"match_id":-1,"home_team":"A","away_team":"B","start_time":"2025-02-01T20:00:00"}`},
		{"missing home_team", `{"match_id":1,"away_team":"B","start_time":"2025-02-01T20:00:00"}`},
		{"missing away_team", `{"match_id":1,"home_team":"A","start_time":"2025-02-01T20:00:00"}`},
		{"missing start_time", `{"match_id":1,"home_team":"A","away_team":"B"}`},
		{"bad start_time", `{"match_id":1,"home_team":"A","away_team":"B","start_time":"not-a-date"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, _, _ := newTestHandlers()
			req := httptest.NewRequest("POST", "/api/v1/matches", strings.NewReader(tc.body))
			w := httptest.NewRecorder()
			h.CreateMatch(w, req)
			if w.Code != http.StatusBadRequest {
				t.Fatalf("got %d, want 400", w.Code)
			}
			var er models.ErrorResponse
			decodeTestJSON(t, w.Body.Bytes(), &er)
			if er.Code != "VALIDATION_ERROR" {
				t.Fatalf("code: got %q", er.Code)
			}
		})
	}
}

func TestCreateMatchCacheFailureStillReturns201(t *testing.T) {
	h, _, cache := newTestHandlers()
	cache.restoreErr = contracts.ErrUnavailable

	body := `{"match_id":1001,"home_team":"Barcelona","away_team":"Real Madrid","start_time":"2025-02-01T20:00:00"}`
	req := httptest.NewRequest("POST", "/api/v1/matches", strings.NewReader(body))
	w := httptest.NewRecorder()
	h.CreateMatch(w, req)

	if w.Code != http.StatusCreated {
		t.Fatalf("got %d, want 201 (DB write succeeded; cache warm-up failed)", w.Code)
	}
}

// --- ListMatches tests ---

func TestListMatchesEmptyReturnsEmptyArray(t *testing.T) {
	h, _, _ := newTestHandlers()
	req := httptest.NewRequest("GET", "/api/v1/matches", nil)
	w := httptest.NewRecorder()
	h.ListMatches(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("got %d", w.Code)
	}
	var resp models.MatchListResponse
	decodeTestJSON(t, w.Body.Bytes(), &resp)
	if resp.Matches == nil {
		t.Fatal("expected [] not null")
	}
	if len(resp.Matches) != 0 {
		t.Fatalf("expected empty, got %d", len(resp.Matches))
	}
}

func TestListMatchesFallsBackWhenCacheEmpty(t *testing.T) {
	h, repo, cache := newTestHandlers()
	// Seed repo with 2 matches.
	_ = repo.CreateMatch(context.Background(), models.MatchState{
		MatchView: models.MatchView{ScoreView: models.ScoreView{MatchID: 2}},
	})
	_ = repo.CreateMatch(context.Background(), models.MatchState{
		MatchView: models.MatchView{ScoreView: models.ScoreView{MatchID: 1}},
	})
	// Cache is configured to answer with an empty success.
	cache.listResult = []models.MatchView{}
	cache.listTotal = 0

	req := httptest.NewRequest("GET", "/api/v1/matches", nil)
	w := httptest.NewRecorder()
	h.ListMatches(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("got %d", w.Code)
	}
	var resp models.MatchListResponse
	decodeTestJSON(t, w.Body.Bytes(), &resp)
	if len(resp.Matches) != 2 {
		t.Fatalf("expected fallback to repo (2 matches), got %d", len(resp.Matches))
	}
	// Sorted by match_id.
	if resp.Matches[0].MatchID != 1 || resp.Matches[1].MatchID != 2 {
		t.Fatalf("expected sorted by match_id, got %+v", resp.Matches)
	}
}

func TestListMatchesUsesCacheWhenNonEmpty(t *testing.T) {
	h, repo, cache := newTestHandlers()
	_ = repo.CreateMatch(context.Background(), models.MatchState{
		MatchView: models.MatchView{ScoreView: models.ScoreView{MatchID: 99}},
	})
	cache.listResult = []models.MatchView{{ScoreView: models.ScoreView{MatchID: 1001}}}
	cache.listTotal = 1

	req := httptest.NewRequest("GET", "/api/v1/matches", nil)
	w := httptest.NewRecorder()
	h.ListMatches(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("got %d", w.Code)
	}
	var resp models.MatchListResponse
	decodeTestJSON(t, w.Body.Bytes(), &resp)
	if len(resp.Matches) != 1 || resp.Matches[0].MatchID != 1001 {
		t.Fatalf("expected cache result, got %+v", resp.Matches)
	}
}

func TestListMatchesRejectsInvalidQuery(t *testing.T) {
	cases := []string{
		"/api/v1/matches?status=bogus",
		"/api/v1/matches?limit=0",
		"/api/v1/matches?limit=501",
		"/api/v1/matches?limit=abc",
		"/api/v1/matches?offset=-1",
	}
	for _, path := range cases {
		t.Run(path, func(t *testing.T) {
			h, _, _ := newTestHandlers()
			req := httptest.NewRequest("GET", path, nil)
			w := httptest.NewRecorder()
			h.ListMatches(w, req)
			if w.Code != http.StatusBadRequest {
				t.Fatalf("got %d, want 400", w.Code)
			}
		})
	}
}

func TestListMatchesDefaultsAndPassthrough(t *testing.T) {
	h, repo, _ := newTestHandlers()
	req := httptest.NewRequest("GET", "/api/v1/matches?status=live", nil)
	w := httptest.NewRecorder()
	h.ListMatches(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("got %d", w.Code)
	}
	if repo.listQuery == nil {
		t.Fatal("repo did not receive a query")
	}
	if repo.listQuery.Status != "live" || repo.listQuery.Limit != 50 || repo.listQuery.Offset != 0 {
		t.Fatalf("unexpected query: %+v", repo.listQuery)
	}
}

func TestListMatchesBothDependenciesUnavailable(t *testing.T) {
	h, repo, cache := newTestHandlers()
	cache.listErr = contracts.ErrUnavailable
	repo.listErr = contracts.ErrUnavailable

	req := httptest.NewRequest("GET", "/api/v1/matches", nil)
	w := httptest.NewRecorder()
	h.ListMatches(w, req)

	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("got %d, want 503", w.Code)
	}
}

// --- GetMatch tests ---

func TestGetMatchCacheHit(t *testing.T) {
	h, _, cache := newTestHandlers()
	_ = cache.RestoreMatch(context.Background(), models.MatchState{
		MatchView: models.MatchView{
			ScoreView: models.ScoreView{MatchID: 1001, HomeTeam: "A", AwayTeam: "B", Score: "2-1", Minute: 78, Status: models.Live},
		},
		LastSeq:   42,
		StatusSeq: 3,
	})

	req := httptest.NewRequest("GET", "/api/v1/matches/1001", nil)
	req.SetPathValue("match_id", "1001")
	w := httptest.NewRecorder()
	h.GetMatch(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("got %d", w.Code)
	}
	// Response must not expose last_seq or status_seq.
	bodyStr := w.Body.String()
	if strings.Contains(bodyStr, "last_seq") || strings.Contains(bodyStr, "status_seq") {
		t.Fatalf("response leaked internal fields: %s", bodyStr)
	}
	var mv models.MatchView
	decodeTestJSON(t, w.Body.Bytes(), &mv)
	if mv.MatchID != 1001 || mv.Score != "2-1" {
		t.Fatalf("unexpected body: %+v", mv)
	}
}

func TestGetMatchCacheMissFallsBackAndRepopulates(t *testing.T) {
	h, repo, cache := newTestHandlers()
	_ = repo.CreateMatch(context.Background(), models.MatchState{
		MatchView: models.MatchView{ScoreView: models.ScoreView{MatchID: 1001, Score: "0-0", Status: models.Scheduled}},
	})

	req := httptest.NewRequest("GET", "/api/v1/matches/1001", nil)
	req.SetPathValue("match_id", "1001")
	w := httptest.NewRecorder()
	h.GetMatch(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("got %d", w.Code)
	}
	if cache.restoreCalls != 1 {
		t.Fatalf("expected cache repopulation on DB fallback, got %d restore calls", cache.restoreCalls)
	}
}

func TestGetMatchUnknownReturns404(t *testing.T) {
	h, _, _ := newTestHandlers()
	req := httptest.NewRequest("GET", "/api/v1/matches/9999", nil)
	req.SetPathValue("match_id", "9999")
	w := httptest.NewRecorder()
	h.GetMatch(w, req)

	if w.Code != http.StatusNotFound {
		t.Fatalf("got %d, want 404", w.Code)
	}
	var er models.ErrorResponse
	decodeTestJSON(t, w.Body.Bytes(), &er)
	if er.Code != "MATCH_NOT_FOUND" {
		t.Fatalf("code: got %q", er.Code)
	}
}

func TestGetMatchInvalidID(t *testing.T) {
	h, _, _ := newTestHandlers()
	for _, id := range []string{"", "abc", "0", "-5"} {
		req := httptest.NewRequest("GET", "/api/v1/matches/"+id, nil)
		req.SetPathValue("match_id", id)
		w := httptest.NewRecorder()
		h.GetMatch(w, req)
		if w.Code != http.StatusBadRequest {
			t.Errorf("id=%q: got %d, want 400", id, w.Code)
		}
	}
}

func TestGetMatchRepositoryUnavailableReturns503(t *testing.T) {
	h, repo, cache := newTestHandlers()
	cache.getErr = contracts.ErrUnavailable
	repo.getErr = contracts.ErrUnavailable

	req := httptest.NewRequest("GET", "/api/v1/matches/1001", nil)
	req.SetPathValue("match_id", "1001")
	w := httptest.NewRecorder()
	h.GetMatch(w, req)

	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("got %d, want 503", w.Code)
	}
}
