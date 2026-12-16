package database

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
)

func testStore(t *testing.T) (*Store, string) {
	t.Helper()
	dsn := os.Getenv("POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("set POSTGRES_TEST_DSN to run PostgreSQL integration tests")
	}
	ctx := context.Background()
	admin, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("test_%d", time.Now().UnixNano())
	if _, err := admin.pool.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.pool.Exec(context.Background(), "DROP SCHEMA "+name+" CASCADE")
		admin.Close()
	})

	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", name)
	u.RawQuery = q.Encode()
	s, err := Open(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)

	sql, err := os.ReadFile("../../../database/init.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, string(sql)); err != nil {
		t.Fatal(err)
	}
	return s, u.String()
}

func newMatch(id int64) models.MatchState {
	var m models.MatchState
	m.MatchID, m.HomeTeam, m.AwayTeam = id, "Barcelona", "Real Madrid"
	m.StartTime = "2025-02-01T20:00:00"
	return m
}

func state(seq, statusSeq int64, score string, status models.Status) models.MatchState {
	var m models.MatchState
	m.MatchID, m.LastSeq, m.StatusSeq, m.Score, m.Status = 1, seq, statusSeq, score, status
	return m
}

func goal(id string, seq int64) models.NormalizedEvent {
	return models.NormalizedEvent{MatchID: 1001, EventID: id, Seq: seq, Type: models.Goal,
		Minute: 12, Score: "1-0", Team: "home", Player: "R. Silva", TS: "2025-02-01T20:12:05Z"}
}

func TestMatches(t *testing.T) {
	s, _ := testStore(t)
	ctx := context.Background()
	for _, id := range []int64{1002, 1001} {
		if err := s.CreateMatch(ctx, newMatch(id)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.CreateMatch(ctx, newMatch(1001)); !errors.Is(err, contracts.ErrAlreadyExists) {
		t.Fatalf("duplicate: %v", err)
	}
	m, err := s.GetMatch(ctx, 1001)
	if err != nil || m.Score != "0-0" || m.Status != models.Scheduled || m.StartTime != "2025-02-01T20:00:00" {
		t.Fatalf("get: %+v %v", m, err)
	}
	if _, err := s.GetMatch(ctx, 9); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
	list, total, err := s.ListMatches(ctx, models.MatchQuery{Limit: 1})
	if err != nil || total != 2 || len(list) != 1 || list[0].MatchID != 1001 {
		t.Fatalf("list: %v %d %v", list, total, err)
	}
	list, total, err = s.ListMatches(ctx, models.MatchQuery{Status: "live"})
	if err != nil || total != 0 || list == nil {
		t.Fatalf("live list: %v %d %v", list, total, err)
	}
}

func TestEventsAreIdempotent(t *testing.T) {
	s, _ := testStore(t)
	ctx := context.Background()
	if err := s.CreateMatch(ctx, newMatch(1001)); err != nil {
		t.Fatal(err)
	}
	update := goal("u1", 3)
	update.Type = models.ScoreUpdate
	for _, e := range []models.NormalizedEvent{goal("b", 2), goal("a", 1), goal("b", 2), update} {
		if err := s.SaveEvent(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	all, err := s.ListEvents(ctx, 1001, 0, 0)
	if err != nil || len(all) != 2 || all[0].EventID != "a" || all[1].EventID != "b" {
		t.Fatalf("events: %+v %v", all, err)
	}
	after, err := s.ListEvents(ctx, 1001, 1, 10)
	if err != nil || len(after) != 1 || after[0].Seq != 2 {
		t.Fatalf("after_seq: %+v %v", after, err)
	}
	unknown := goal("x", 1)
	unknown.MatchID = 5
	if err := s.SaveEvent(ctx, unknown); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("unknown match: %v", err)
	}
	bad := goal("y", 4)
	bad.Minute = 500
	if err := s.SaveEvent(ctx, bad); !errors.Is(err, ErrRejected) {
		t.Fatalf("bad minute: %v", err)
	}
}

func TestSnapshotsAndRecovery(t *testing.T) {
	s, dsn := testStore(t)
	ctx := context.Background()
	if err := s.CreateMatch(ctx, newMatch(1001)); err != nil {
		t.Fatal(err)
	}
	newer := state(10, 4, "2-1", models.Finished)
	newer.MatchID, newer.Minute, newer.Cards.Away.Red = 1001, 90, 1
	stale := state(8, 2, "1-1", models.Live)
	stale.MatchID = 1001
	for _, m := range []models.MatchState{newer, stale} {
		if err := s.SaveSnapshot(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.SaveEvent(ctx, goal("g", 9)); err != nil {
		t.Fatal(err)
	}

	restarted, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	r, err := restarted.LoadRecovery(ctx, 1001)
	if err != nil {
		t.Fatal(err)
	}
	m := r.State
	if m.Score != "2-1" || m.Minute != 90 || m.Status != models.Finished || m.LastSeq != 10 ||
		m.StatusSeq != 4 || m.Cards.Away.Red != 1 || r.FinishedAt.IsZero() || len(r.Events) != 1 {
		t.Fatalf("recovery: %+v", r)
	}
	missing := stale
	missing.MatchID = 7
	if err := s.SaveSnapshot(ctx, missing); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
}
