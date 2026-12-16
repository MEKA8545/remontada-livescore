package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	"github.com/MEKA8545/remontada-livescore/backend/internal/server"
	"net/http"
	"net/http/httptest"
	"testing"
)

type readerFunc func(context.Context, int64) (models.MatchState, error)

func (f readerFunc) GetMatch(ctx context.Context, id int64) (models.MatchState, error) {
	return f(ctx, id)
}

type fakeScoreCache struct {
	get     readerFunc
	restore func(context.Context, models.MatchState) error
}

func (f fakeScoreCache) GetMatch(ctx context.Context, id int64) (models.MatchState, error) {
	return f.get(ctx, id)
}
func (f fakeScoreCache) RestoreMatch(ctx context.Context, m models.MatchState) error {
	return f.restore(ctx, m)
}
func state(score string) models.MatchState {
	return models.MatchState{MatchView: models.MatchView{ScoreView: models.ScoreView{MatchID: 1001, HomeTeam: "A", AwayTeam: "B", Score: score, Minute: 78, Status: models.Live}}}
}
func request(t *testing.T, c ScoreCache, d ScoreReader, path string, code int) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	server.NewRouter(server.Handlers{GetScore: NewScoreHandler(c, d)}).ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	if w.Code != code {
		t.Fatalf("status %d want %d: %s", w.Code, code, w.Body.String())
	}
	return w
}
func TestScoreHitAndWireShape(t *testing.T) {
	c := fakeScoreCache{get: func(context.Context, int64) (models.MatchState, error) { return state("2-1"), nil }}
	db := readerFunc(func(context.Context, int64) (models.MatchState, error) {
		t.Fatal("DB called on hit")
		return models.MatchState{}, nil
	})
	w := request(t, c, db, "/api/v1/matches/1001/score", 200)
	var body map[string]any
	if e := json.Unmarshal(w.Body.Bytes(), &body); e != nil {
		t.Fatal(e)
	}
	if len(body) != 6 || body["score"] != "2-1" || body["match_id"] != float64(1001) {
		t.Fatalf("wire shape %v", body)
	}
}
func TestScoreMissAndConcurrentUpdate(t *testing.T) {
	loaded := false
	dbCalls := 0
	c := fakeScoreCache{get: func(context.Context, int64) (models.MatchState, error) {
		if !loaded {
			return models.MatchState{}, contracts.ErrNotFound
		}
		return state("3-1"), nil
	}, restore: func(_ context.Context, m models.MatchState) error {
		if m.Score != "2-1" {
			t.Fatal("wrong DB state")
		}
		loaded = true
		return nil
	}}
	db := readerFunc(func(context.Context, int64) (models.MatchState, error) { dbCalls++; return state("2-1"), nil })
	w := request(t, c, db, "/api/v1/matches/1001/score", 200)
	var body models.ScoreView
	if e := json.Unmarshal(w.Body.Bytes(), &body); e != nil || body.Score != "3-1" || dbCalls != 1 {
		t.Fatalf("stale fallback %v %v", body, e)
	}
}
func TestScoreErrors(t *testing.T) {
	miss := fakeScoreCache{get: func(context.Context, int64) (models.MatchState, error) {
		return models.MatchState{}, contracts.ErrNotFound
	}}
	db := readerFunc(func(context.Context, int64) (models.MatchState, error) {
		return models.MatchState{}, contracts.ErrNotFound
	})
	request(t, miss, db, "/api/v1/matches/1001/score", 404)
	request(t, miss, db, "/api/v1/matches/no/score", 400)
	bad := fakeScoreCache{get: func(context.Context, int64) (models.MatchState, error) {
		return models.MatchState{}, errors.New("network down")
	}}
	request(t, bad, db, "/api/v1/matches/1001/score", 503)
	db = readerFunc(func(context.Context, int64) (models.MatchState, error) {
		return models.MatchState{}, contracts.ErrUnavailable
	})
	request(t, miss, db, "/api/v1/matches/1001/score", 503)
}
