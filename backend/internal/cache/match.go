package cache

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	"github.com/redis/go-redis/v9"
)

const utcFormat = "2006-01-02T15:04:05.000000000Z"

var scorePattern = regexp.MustCompile(`^[0-9]+-[0-9]+$`)
var ErrRecoveryRequired = fmt.Errorf("%w: complete match recovery required", contracts.ErrUnavailable)

func ValidScore(s string) bool { return scorePattern.MatchString(s) }
func ParseTime(s string) (time.Time, error) {
	if t, e := time.Parse(time.RFC3339Nano, s); e == nil {
		return t.UTC(), nil
	}
	t, e := time.Parse("2006-01-02T15:04:05", s)
	return t.UTC(), e
}
func FormatTime(t time.Time) string { return t.UTC().Format(utcFormat) }
func validStatus(v models.Status) bool {
	return v == models.Scheduled || v == models.Live || v == models.HalfTime || v == models.Finished
}
func validateState(m models.MatchState) error {
	if m.MatchID <= 0 || m.HomeTeam == "" || m.AwayTeam == "" || !ValidScore(m.Score) || m.Minute < 0 || m.Minute > 150 || !validStatus(m.Status) || m.LastSeq < 0 || m.StatusSeq < 0 || m.Cards.Home.Yellow < 0 || m.Cards.Home.Red < 0 || m.Cards.Away.Yellow < 0 || m.Cards.Away.Red < 0 {
		return errors.New("invalid match state")
	}
	if _, e := ParseTime(m.StartTime); e != nil {
		return fmt.Errorf("invalid start_time: %w", e)
	}
	if _, e := ParseTime(m.UpdatedAt); e != nil {
		return fmt.Errorf("invalid updated_at: %w", e)
	}
	return nil
}

// DecodeState is shared with the atomic event processor; all required fields
// must be present. A missing/corrupt hash is not silently interpreted as 0-0.
func DecodeState(id int64, h map[string]string) (models.MatchState, error) {
	if len(h) == 0 {
		return models.MatchState{}, contracts.ErrNotFound
	}
	m := models.MatchState{}
	m.MatchID = id
	m.HomeTeam = h["home_team"]
	m.AwayTeam = h["away_team"]
	m.StartTime = h["start_time"]
	m.Score = h["score"]
	m.Status = models.Status(h["status"])
	m.UpdatedAt = h["updated_at"]
	for _, f := range []struct {
		k string
		p *int
	}{{"minute", &m.Minute}, {"yh", &m.Cards.Home.Yellow}, {"rh", &m.Cards.Home.Red}, {"ya", &m.Cards.Away.Yellow}, {"ra", &m.Cards.Away.Red}} {
		v, e := strconv.Atoi(h[f.k])
		if e != nil {
			return m, unavailable(fmt.Errorf("invalid hash field %s", f.k))
		}
		*f.p = v
	}
	for _, f := range []struct {
		k string
		p *int64
	}{{"last_seq", &m.LastSeq}, {"status_seq", &m.StatusSeq}} {
		v, e := strconv.ParseInt(h[f.k], 10, 64)
		if e != nil {
			return m, unavailable(fmt.Errorf("invalid hash field %s", f.k))
		}
		*f.p = v
	}
	if e := validateState(m); e != nil {
		return m, unavailable(e)
	}
	if m.Status == models.Finished {
		deadline, err := strconv.ParseInt(h["_expires_at_ms"], 10, 64)
		if err != nil || deadline <= 0 {
			return m, unavailable(errors.New("invalid finished deadline"))
		}
		m.FinishedAt = time.UnixMilli(deadline).UTC().Add(-24 * time.Hour)
	}
	return m, nil
}
func (s *Store) GetMatch(ctx context.Context, id int64) (models.MatchState, error) {
	h, e := s.client.HGetAll(ctx, MatchKey(id)).Result()
	if e != nil {
		return models.MatchState{}, unavailable(e)
	}
	return DecodeState(id, h)
}
func (s *Store) MatchExists(ctx context.Context, id int64) (bool, error) {
	ok, e := s.client.SIsMember(ctx, IDsKey, strconv.FormatInt(id, 10)).Result()
	if e != nil {
		return false, unavailable(e)
	}
	return ok, nil
}

// ListMatches returns a complete cache result or ErrUnavailable. For expired
// matches the caller must use the durable repository, not a partial list.
func (s *Store) ListMatches(ctx context.Context, q models.MatchQuery) ([]models.MatchView, int, error) {
	if q.Status == "" {
		q.Status = "all"
	}
	if q.Limit == 0 {
		q.Limit = 50
	}
	if q.Limit < 1 || q.Limit > 500 || q.Offset < 0 {
		return nil, 0, errors.New("invalid pagination")
	}
	switch q.Status {
	case "all", "live", "scheduled", "finished":
	default:
		return nil, 0, errors.New("invalid status filter")
	}
	key := IDsKey
	if q.Status == "live" {
		key = LiveKey
	}
	ids, e := s.client.SMembers(ctx, key).Result()
	if e != nil {
		return nil, 0, unavailable(e)
	}
	nums := make([]int64, 0, len(ids))
	for _, v := range ids {
		id, e := strconv.ParseInt(v, 10, 64)
		if e != nil || id <= 0 {
			return nil, 0, unavailable(errors.New("invalid match id in index"))
		}
		nums = append(nums, id)
	}
	sort.Slice(nums, func(i, j int) bool { return nums[i] < nums[j] })
	matches := make([]models.MatchView, 0)
	for _, id := range nums {
		m, e := s.GetMatch(ctx, id)
		if e != nil {
			return nil, 0, unavailable(e)
		}
		if q.Status == "all" || (q.Status == "live" && (m.Status == models.Live || m.Status == models.HalfTime)) || (q.Status == "scheduled" && m.Status == models.Scheduled) || (q.Status == "finished" && m.Status == models.Finished) {
			matches = append(matches, m.MatchView)
		}
	}
	total := len(matches)
	start := q.Offset
	if start > total {
		start = total
	}
	end := start + q.Limit
	if end > total {
		end = total
	}
	return matches[start:end], total, nil
}

// Recovery is a durable snapshot plus the complete unique timeline for the
// match, obtained from a consistent DB read. FinishedAt is server transition
// time, not the producer's event timestamp (zero permits a documented fallback).
type Recovery struct {
	State      models.MatchState
	Events     []models.TimelineEvent
	FinishedAt time.Time
}

// RecoveryLoader is an optional integration seam for module D, deliberately
// local to this package so shared interfaces need not be modified.
type RecoveryLoader interface {
	LoadMatchRecovery(context.Context, int64) (Recovery, error)
}

func initial(m models.MatchState) bool {
	return m.LastSeq == 0 && m.StatusSeq == 0 && m.Status == models.Scheduled && m.Score == "0-0" && m.Minute == 0 && m.Cards == (models.Cards{})
}

// RestoreMatch never overwrites a present ready hash. An initial state must
// represent a genuinely newly created match, not a possibly lagging DB read.
// Noninitial snapshots without
// history are readable for score requests but cannot process events until a
// full recovery is supplied, preventing double counting after cache loss.
func (s *Store) RestoreMatch(ctx context.Context, m models.MatchState) error {
	return s.restore(ctx, Recovery{State: m}, initial(m))
}

// RestoreScoreSnapshot is for DB fallback when the durable timeline is not
// available. Even an apparently initial DB row may lag already persisted events.
func (s *Store) RestoreScoreSnapshot(ctx context.Context, m models.MatchState) error {
	return s.restore(ctx, Recovery{State: m}, false)
}

// RecoveredState computes the same snapshot that RestoreWithEvents will write.
// It is also used for finished matches whose expiry prevents a cache refill.
func RecoveredState(r Recovery) (models.MatchState, error) {
	if err := validateState(r.State); err != nil {
		return models.MatchState{}, err
	}
	m, _, _, err := reconcile(r.State, r.Events)
	return m, err
}

// RestoreWithEvents can upgrade a read-only snapshot to a fully ready match.
func (s *Store) RestoreWithEvents(ctx context.Context, r Recovery) error {
	return s.restore(ctx, r, true)
}

var restoreScript = redis.NewScript(restoreLua)

func (s *Store) restore(ctx context.Context, r Recovery, ready bool) error {
	m := r.State
	if e := validateState(m); e != nil {
		return e
	}
	updated, _ := ParseTime(m.UpdatedAt)
	m.UpdatedAt = FormatTime(updated)
	var members, ids []string
	if ready {
		var e error
		m, members, ids, e = reconcile(m, r.Events)
		if e != nil {
			return e
		}
	}
	deadline := int64(0)
	if m.Status == models.Finished {
		f := r.FinishedAt
		if f.IsZero() {
			f = m.FinishedAt
		}
		if f.IsZero() {
			f = updated
		}
		deadline = f.Add(24 * time.Hour).UnixMilli()
	}
	args := []any{strconv.FormatInt(m.MatchID, 10), m.HomeTeam, m.AwayTeam, m.StartTime, m.Score, m.Minute, string(m.Status), strconv.FormatInt(m.LastSeq, 10), strconv.FormatInt(m.StatusSeq, 10), m.Cards.Home.Yellow, m.Cards.Home.Red, m.Cards.Away.Yellow, m.Cards.Away.Red, m.UpdatedAt, "0", deadline, len(members)}
	if ready {
		args[14] = "1"
	}
	for i, v := range members {
		args = append(args, ids[i], v)
	}
	code, e := restoreScript.Run(ctx, s.client, Keys(m.MatchID), args...).Int()
	if e != nil {
		return unavailable(e)
	}
	switch code {
	case 0, 1, 2:
		return nil
	case 3:
		return ErrRecoveryRequired
	default:
		return unavailable(fmt.Errorf("unexpected restore result %d", code))
	}
}
