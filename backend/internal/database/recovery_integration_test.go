package database

import (
	"context"
	"crypto/rand"
	"errors"
	"math/big"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/cache"
	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	"github.com/MEKA8545/remontada-livescore/backend/internal/processor"
	"github.com/redis/go-redis/v9"
)

// TestRedisPostgresRecovery exercises real stores, with a temporary SQL schema
// and a unique match in an isolated nonzero Redis test database.
func TestRedisPostgresRecovery(t *testing.T) {
	raw := os.Getenv("REDIS_TEST_URL")
	if raw == "" {
		t.Skip("set REDIS_TEST_URL for Redis integration tests")
	}
	opt, err := redis.ParseURL(raw)
	if err != nil {
		t.Fatal(err)
	}
	if opt.DB == 0 {
		t.Fatal("use an isolated nonzero Redis test database")
	}
	opt.MaxRetries = -1
	opt.ContextTimeoutEnabled = true
	db, _ := testStore(t)
	client := redis.NewClient(opt)
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	randomID, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	if err != nil {
		t.Fatal(err)
	}
	id := randomID.Int64() + 1
	keys := []string{cache.MatchKey(id), cache.EventsKey(id), cache.SeenKey(id)}
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if err := client.Del(c, keys...).Err(); err != nil {
			t.Error(err)
		}
		for _, key := range []string{cache.IDsKey, cache.LiveKey} {
			if err := client.SRem(c, key, strconv.FormatInt(id, 10)).Err(); err != nil {
				t.Error(err)
			}
		}
	})
	if err := db.CreateMatch(ctx, newMatch(id)); err != nil {
		t.Fatal(err)
	}
	state, err := db.GetMatch(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	store := cache.New(client)
	if err := store.RestoreMatch(ctx, state); err != nil {
		t.Fatal(err)
	}
	p := processor.New(client)
	writer := NewSnapshotWriter(db, time.Second)
	ts := cache.FormatTime(time.Now())
	card := models.NormalizedEvent{MatchID: id, EventID: "card-12", Seq: 12, Type: models.RedCard, Team: "away", Player: "Player", Reason: "SECOND_YELLOW", Score: "1-0", Minute: 35, TS: ts}
	for _, e := range []models.NormalizedEvent{
		{MatchID: id, EventID: "kickoff-1", Seq: 1, Type: models.Kickoff, Score: "0-0", Minute: 0, TS: ts},
		{MatchID: id, EventID: "goal-2", Seq: 2, Type: models.Goal, Team: "home", Player: "Player", Score: "1-0", Minute: 12, TS: ts},
		{MatchID: id, EventID: "score-30", Seq: 30, Type: models.ScoreUpdate, Score: "3-1", Minute: 78, TS: ts},
		card,
	} {
		r, err := p.Apply(ctx, e)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.SaveEvent(ctx, e); err != nil {
			t.Fatal(err)
		}
		writer.Add(r.State)
	}
	// Simulate the durable handoff before acknowledging Kafka messages.
	if err := writer.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	before, err := store.GetMatch(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if before.Score != "3-1" || before.Minute != 78 || before.Status != models.Live || before.LastSeq != 30 || before.StatusSeq != 1 || before.Cards.Away.Yellow != 1 || before.Cards.Away.Red != 1 {
		t.Fatalf("unexpected original state: %+v", before)
	}
	// Remove only this test match's cache keys, never FLUSHDB.
	if err := client.Del(ctx, keys...).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetMatch(ctx, id); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected cache miss: %v", err)
	}
	var loader cache.RecoveryLoader = db
	r, err := loader.LoadMatchRecovery(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Events) != 3 {
		t.Fatalf("durable timeline must contain 3 events, got %d", len(r.Events))
	}
	if err := store.RestoreWithEvents(ctx, r); err != nil {
		t.Fatal(err)
	}
	after, err := store.GetMatch(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if after.Score != before.Score || after.Minute != before.Minute || after.Status != before.Status || after.LastSeq != before.LastSeq || after.StatusSeq != before.StatusSeq || after.Cards != before.Cards {
		t.Fatalf("recovered state differs: before=%+v after=%+v", before, after)
	}
	events, err := store.ListEvents(ctx, id, 0, 100)
	if err != nil || len(events) != 3 || events[0].Seq != 1 || events[1].Seq != 2 || events[2].Seq != 12 {
		t.Fatalf("recovered timeline: %+v, %v", events, err)
	}
	dup, err := p.Apply(ctx, card)
	if err != nil || !dup.Duplicate || dup.State.Cards.Away.Yellow != 1 || dup.State.Cards.Away.Red != 1 {
		t.Fatalf("duplicate after recovery: %+v, %v", dup, err)
	}
	next, err := p.Apply(ctx, models.NormalizedEvent{MatchID: id, EventID: "score-31", Seq: 31, Type: models.ScoreUpdate, Score: "4-1", Minute: 80, TS: ts})
	if err != nil || !next.StateChanged || next.State.LastSeq != 31 || next.State.Score != "4-1" {
		t.Fatalf("new event after recovery: %+v, %v", next, err)
	}

	t.Run("finished deadline survives delayed snapshot and recovery", func(t *testing.T) {
		full := models.NormalizedEvent{MatchID: id, EventID: "fulltime-40", Seq: 40, Type: models.FullTime, Score: "4-1", Minute: 90, TS: ts}
		finished, err := p.Apply(ctx, full)
		if err != nil {
			t.Fatal(err)
		}
		if finished.State.FinishedAt.IsZero() {
			t.Fatal("processor did not propagate finish time")
		}
		deadline, err := client.HGet(ctx, cache.MatchKey(id), "_expires_at_ms").Int64()
		if err != nil {
			t.Fatal(err)
		}
		if finished.State.FinishedAt.Add(24*time.Hour).UnixMilli() != deadline {
			t.Fatal("finish time differs from Redis deadline")
		}
		if err := db.SaveEvent(ctx, full); err != nil {
			t.Fatal(err)
		}
		writer.Add(next.State)
		writer.Add(finished.State)
		writer.Add(next.State) // A stale buffered state must not overwrite FinishedAt.
		time.Sleep(50 * time.Millisecond)
		if err := writer.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		r, err := loader.LoadMatchRecovery(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if !r.FinishedAt.Equal(finished.State.FinishedAt) {
			t.Fatalf("durable finish time changed: got %v, want %v", r.FinishedAt, finished.State.FinishedAt)
		}
		if err := client.Del(ctx, keys...).Err(); err != nil {
			t.Fatal(err)
		}
		if err := store.RestoreWithEvents(ctx, r); err != nil {
			t.Fatal(err)
		}
		gotDeadline, err := client.HGet(ctx, cache.MatchKey(id), "_expires_at_ms").Int64()
		if err != nil || gotDeadline != deadline {
			t.Fatalf("expiry changed: got %d, want %d, err %v", gotDeadline, deadline, err)
		}
		for _, key := range keys {
			ttl, err := client.PTTL(ctx, key).Result()
			if err != nil || ttl < 23*time.Hour || ttl > 24*time.Hour {
				t.Fatalf("invalid TTL for %s: %v, %v", key, ttl, err)
			}
		}
		// Simulate an expired durable match only in the temporary test schema.
		if _, err := db.pool.Exec(ctx, "UPDATE matches SET finished_at=$2 WHERE match_id=$1", id, time.Now().UTC().Add(-25*time.Hour)); err != nil {
			t.Fatal(err)
		}
		if err := client.Del(ctx, keys...).Err(); err != nil {
			t.Fatal(err)
		}
		r, err = loader.LoadMatchRecovery(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.RestoreWithEvents(ctx, r); err != nil {
			t.Fatal(err)
		}
		if n, err := client.Exists(ctx, keys...).Result(); err != nil || n != 0 {
			t.Fatalf("expired match was recached: %d, %v", n, err)
		}
	})
}
