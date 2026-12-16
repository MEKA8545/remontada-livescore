package processor_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"math/big"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/cache"
	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	"github.com/MEKA8545/remontada-livescore/backend/internal/processor"
	"github.com/redis/go-redis/v9"
)

func fixture(t *testing.T) (context.Context, *redis.Client, *cache.Store, *processor.Processor, models.MatchState) {
	t.Helper()
	url := os.Getenv("REDIS_TEST_URL")
	if url == "" {
		t.Skip("set REDIS_TEST_URL to an isolated Redis DB, e.g. redis://127.0.0.1:6379/15")
	}
	opt, e := redis.ParseURL(url)
	if e != nil {
		t.Fatal(e)
	}
	if opt.DB == 0 {
		t.Fatal("use isolated nonzero DB for tests")
	}
	opt.MaxRetries = -1
	opt.ContextTimeoutEnabled = true
	client := redis.NewClient(opt)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	t.Cleanup(func() { client.Close() })
	store := cache.New(client)
	if e = store.Ping(ctx); e != nil {
		t.Fatal(e)
	}
	randomID, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	if err != nil {
		t.Fatal(err)
	}
	id := randomID.Int64() + 1
	state := models.MatchState{MatchView: models.MatchView{ScoreView: models.ScoreView{MatchID: id, HomeTeam: "Barcelona", AwayTeam: "Madrid", Score: "0-0", Status: models.Scheduled}, StartTime: cache.FormatTime(time.Now()), UpdatedAt: cache.FormatTime(time.Now())}}
	t.Cleanup(func() {
		c, x := context.WithTimeout(context.Background(), 3*time.Second)
		defer x()
		if e := client.Del(c, cache.MatchKey(id), cache.EventsKey(id), cache.SeenKey(id)).Err(); e != nil {
			t.Error(e)
		}
		client.SRem(c, cache.IDsKey, strconv.FormatInt(id, 10))
		client.SRem(c, cache.LiveKey, strconv.FormatInt(id, 10))
	})
	if e = store.RestoreMatch(ctx, state); e != nil {
		t.Fatal(e)
	}
	return ctx, client, store, processor.New(client), state
}
func ev(id, seq int64, typ models.EventType, score string, minute int) models.NormalizedEvent {
	return models.NormalizedEvent{MatchID: id, Seq: seq, Type: typ, Score: score, Minute: minute, EventID: fmt.Sprintf("e-%d", seq), Team: "home", Player: "Player", TS: cache.FormatTime(time.Now())}
}
func apply(t *testing.T, ctx context.Context, p *processor.Processor, e models.NormalizedEvent) models.ApplyResult {
	t.Helper()
	r, err := p.Apply(ctx, e)
	if err != nil {
		t.Fatal(err)
	}
	return r
}
func TestOrderingDedupCardsTTL(t *testing.T) {
	ctx, client, s, p, m := fixture(t)
	id := m.MatchID
	apply(t, ctx, p, ev(id, 30, models.ScoreUpdate, "3-1", 78))
	r := apply(t, ctx, p, ev(id, 1, models.Kickoff, "0-0", 0))
	if r.State.Status != models.Live || r.State.Score != "3-1" || r.State.Minute != 78 || r.State.StatusSeq != 1 {
		t.Fatalf("independent seq failed: %+v", r)
	}
	card := ev(id, 12, models.RedCard, "1-0", 15)
	card.Team = "away"
	card.Reason = "SECOND_YELLOW"
	r = apply(t, ctx, p, card)
	if r.State.Cards.Away.Yellow != 1 || r.State.Cards.Away.Red != 1 || r.State.Score != "3-1" || r.Stale {
		t.Fatalf("late card: %+v", r)
	}
	r = apply(t, ctx, p, card)
	if !r.Duplicate || r.State.Cards.Away.Red != 1 {
		t.Fatalf("duplicate: %+v", r)
	}
	apply(t, ctx, p, ev(id, 20, models.HalfTimeEvent, "1-0", 45))
	apply(t, ctx, p, ev(id, 25, models.SecondHalf, "1-0", 46))
	r = apply(t, ctx, p, ev(id, 19, models.HalfTimeEvent, "1-0", 44))
	if r.State.Status != models.Live || r.State.StatusSeq != 25 {
		t.Fatal("status regressed")
	}
	r = apply(t, ctx, p, ev(id, 29, models.ScoreUpdate, "0-0", 5))
	if !r.Stale || r.State.Score != "3-1" {
		t.Fatal("stale snapshot")
	}
	timeline, e := s.ListEvents(ctx, id, 0, 100)
	if e != nil || len(timeline) != 5 {
		t.Fatalf("timeline %v %v", timeline, e)
	}
	for i := 1; i < len(timeline); i++ {
		if timeline[i].Seq <= timeline[i-1].Seq {
			t.Fatal("timeline unordered")
		}
	}
	timeline, e = s.ListEvents(ctx, id, 12, 2)
	if e != nil || len(timeline) != 2 || timeline[0].Seq != 19 || timeline[1].Seq != 20 {
		t.Fatalf("cursor %v %v", timeline, e)
	}
	if live, e := client.SIsMember(ctx, cache.LiveKey, id).Result(); e != nil || !live {
		t.Fatal("missing live match")
	}
	apply(t, ctx, p, ev(id, 50, models.FullTime, "3-1", 90))
	before, e := client.PTTL(ctx, cache.MatchKey(id)).Result()
	if e != nil || before < 23*time.Hour || before > 24*time.Hour {
		t.Fatalf("bad TTL %v %v", before, e)
	}
	time.Sleep(20 * time.Millisecond)
	apply(t, ctx, p, ev(id, 40, models.YellowCard, "3-1", 85))
	for _, key := range []string{cache.MatchKey(id), cache.EventsKey(id), cache.SeenKey(id)} {
		ttl, e := client.PTTL(ctx, key).Result()
		if e != nil || ttl > before || ttl < 23*time.Hour {
			t.Fatalf("TTL refreshed or missing: %s %v %v", key, ttl, e)
		}
	}
	if live, e := client.SIsMember(ctx, cache.LiveKey, id).Result(); e != nil || live {
		t.Fatal("finished in live index")
	}
	if exists, e := s.MatchExists(ctx, id); e != nil || !exists {
		t.Fatal("missing known match")
	}
}
func TestConcurrentDuplicateAndOrdering(t *testing.T) {
	ctx, _, s, p, m := fixture(t)
	id := m.MatchID
	apply(t, ctx, p, ev(id, 1, models.Kickoff, "0-0", 0))
	var wg sync.WaitGroup
	errs := make(chan error, 128)
	for i := 2; i <= 65; i++ {
		e := ev(id, int64(i), models.YellowCard, "1-0", i)
		for j := 0; j < 2; j++ {
			wg.Add(1)
			go func(e models.NormalizedEvent) {
				defer wg.Done()
				_, err := p.Apply(ctx, e)
				if err != nil {
					errs <- err
				}
			}(e)
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	r, e := s.GetMatch(ctx, id)
	if e != nil || r.Cards.Home.Yellow != 64 || r.LastSeq != 65 || r.Minute != 65 {
		t.Fatalf("bad concurrent state %+v %v", r, e)
	}
}
func TestRecoveryAndRace(t *testing.T) {
	ctx, client, s, p, m := fixture(t)
	id := m.MatchID
	k := ev(id, 1, models.Kickoff, "0-0", 0)
	c := ev(id, 2, models.YellowCard, "0-0", 1)
	apply(t, ctx, p, k)
	apply(t, ctx, p, c)
	old, e := s.GetMatch(ctx, id)
	if e != nil {
		t.Fatal(e)
	}
	history, e := s.ListEvents(ctx, id, 0, 100)
	if e != nil {
		t.Fatal(e)
	}
	apply(t, ctx, p, ev(id, 3, models.ScoreUpdate, "2-0", 20))
	if e = s.RestoreMatch(ctx, old); e != nil {
		t.Fatal(e)
	}
	now, e := s.GetMatch(ctx, id)
	if e != nil || now.Score != "2-0" {
		t.Fatal("restore overwrote newer state")
	}
	if e = client.Del(ctx, cache.MatchKey(id), cache.EventsKey(id), cache.SeenKey(id)).Err(); e != nil {
		t.Fatal(e)
	}
	if e = s.RestoreMatch(ctx, now); e != nil {
		t.Fatal(e)
	}
	if _, e = p.Apply(ctx, c); !errors.Is(e, cache.ErrRecoveryRequired) {
		t.Fatalf("unsafe snapshot processing: %v", e)
	}
	if e = s.RestoreWithEvents(ctx, cache.Recovery{State: now, Events: history}); e != nil {
		t.Fatal(e)
	}
	r := apply(t, ctx, p, c)
	if !r.Duplicate || r.State.Cards.Home.Yellow != 1 {
		t.Fatal("recovery lost dedup")
	}
	if e = client.Del(ctx, cache.SeenKey(id)).Err(); e != nil {
		t.Fatal(e)
	}
	if _, e = p.Apply(ctx, c); !errors.Is(e, cache.ErrRecoveryRequired) {
		t.Fatalf("partial loss not detected: %v", e)
	}
}
func TestInt64AndMissingMatch(t *testing.T) {
	ctx, client, s, p, m := fixture(t)
	id := m.MatchID
	apply(t, ctx, p, ev(id, math.MaxInt64, models.Goal, "2-0", 2))
	apply(t, ctx, p, ev(id, math.MaxInt64-1, models.Goal, "1-0", 1))
	r, e := s.GetMatch(ctx, id)
	if e != nil || r.Score != "2-0" {
		t.Fatal("large seq precision")
	}
	events, e := s.ListEvents(ctx, id, math.MaxInt64-2, 100)
	if e != nil || len(events) != 2 || events[0].Seq != math.MaxInt64-1 || events[1].Seq != math.MaxInt64 {
		t.Fatalf("large timeline %v %v", events, e)
	}
	if e = client.Del(ctx, cache.MatchKey(id)).Err(); e != nil {
		t.Fatal(e)
	}
	if _, e = p.Apply(ctx, ev(id, 1, models.Kickoff, "0-0", 0)); !errors.Is(e, contracts.ErrNotFound) {
		t.Fatalf("expected not found: %v", e)
	}
}
