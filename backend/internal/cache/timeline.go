package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	"github.com/redis/go-redis/v9"
)

func StatusFor(t models.EventType) models.Status {
	switch t {
	case models.Kickoff, models.SecondHalf:
		return models.Live
	case models.HalfTimeEvent:
		return models.HalfTime
	case models.FullTime:
		return models.Finished
	}
	return ""
}

// TimelineMember encodes valid JSON ordered lexicographically by exact seq.
func TimelineMember(e models.TimelineEvent) (string, error) {
	if e.Seq <= 0 || e.EventID == "" || e.Type == models.ScoreUpdate {
		return "", errors.New("invalid timeline event")
	}
	// A separate wire struct omits seq, which is written first with JSON whitespace.
	b, err := json.Marshal(struct {
		EventID string           `json:"event_id"`
		Type    models.EventType `json:"type"`
		Minute  int              `json:"minute"`
		Score   string           `json:"score"`
		Team    string           `json:"team,omitempty"`
		Player  string           `json:"player,omitempty"`
		Reason  string           `json:"reason,omitempty"`
		TS      string           `json:"ts"`
	}{e.EventID, e.Type, e.Minute, e.Score, e.Team, e.Player, e.Reason, e.TS})
	if err != nil {
		return "", err
	}
	return seqPrefix(e.Seq) + string(b[1:]), nil
}

// ValidateEvent is defensive validation of normalized internal events. Legacy
// defaults/IDs should be assigned before Kafka publish by the ingestion owner.
func ValidateEvent(e models.NormalizedEvent) error {
	if e.MatchID <= 0 || e.Seq <= 0 || e.Minute < 0 || e.Minute > 150 || !ValidScore(e.Score) {
		return errors.New("invalid normalized event fields")
	}
	if _, err := ParseTime(e.TS); err != nil {
		return fmt.Errorf("invalid event timestamp: %w", err)
	}
	switch e.Type {
	case models.Goal, models.YellowCard, models.RedCard:
		if (e.Team != "home" && e.Team != "away") || strings.TrimSpace(e.Player) == "" {
			return errors.New("invalid team/player")
		}
	case models.Kickoff, models.HalfTimeEvent, models.SecondHalf, models.FullTime, models.ScoreUpdate:
	default:
		return errors.New("invalid event type")
	}
	if e.Type == models.RedCard && e.Reason != "" && e.Reason != "STRAIGHT_RED" && e.Reason != "SECOND_YELLOW" {
		return errors.New("invalid red card reason")
	}
	return nil
}

// reconcile rebuilds card counts from the full durable timeline. The snapshot
// can lag durable timeline events because database snapshots are coalesced.
// A snapshot newer than the timeline is kept for score/minute and status.
func reconcile(m models.MatchState, events []models.TimelineEvent) (models.MatchState, []string, []string, error) {
	ordered := append([]models.TimelineEvent(nil), events...)
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].Seq == ordered[j].Seq {
			return ordered[i].EventID < ordered[j].EventID
		}
		return ordered[i].Seq < ordered[j].Seq
	})
	prevCards := m.Cards
	var latestStatusSeq int64
	var latestStatus models.Status
	m.Cards = models.Cards{}
	seen := map[string]string{}
	members := make([]string, 0, len(ordered))
	ids := make([]string, 0, len(ordered))
	for _, e := range ordered {
		if e.Type == models.ScoreUpdate {
			return m, nil, nil, errors.New("SCORE_UPDATE is not a durable timeline event")
		}
		if err := ValidateEvent(models.NormalizedEvent{MatchID: m.MatchID, Type: e.Type, Score: e.Score, Minute: e.Minute, Seq: e.Seq, EventID: e.EventID, Team: e.Team, Player: e.Player, Reason: e.Reason, TS: e.TS}); err != nil {
			return m, nil, nil, err
		}
		member, err := TimelineMember(e)
		if err != nil {
			return m, nil, nil, err
		}
		if old, ok := seen[e.EventID]; ok {
			if old != member {
				return m, nil, nil, errors.New("conflicting durable event IDs")
			}
			continue
		}
		seen[e.EventID] = member
		members = append(members, member)
		ids = append(ids, e.EventID)
		if e.Seq > m.LastSeq {
			m.Score = e.Score
			m.Minute = e.Minute
			m.LastSeq = e.Seq
		}
		if st := StatusFor(e.Type); st != "" {
			if e.Seq > latestStatusSeq {
				latestStatusSeq = e.Seq
				latestStatus = st
			}
			if e.Seq > m.StatusSeq {
				m.Status = st
				m.StatusSeq = e.Seq
			}
		}
		c := &m.Cards.Home
		if e.Team == "away" {
			c = &m.Cards.Away
		}
		switch e.Type {
		case models.YellowCard:
			c.Yellow++
		case models.RedCard:
			c.Red++
			if e.Reason == "SECOND_YELLOW" {
				c.Yellow++
			}
		}
	}
	if m.StatusSeq > 0 && (latestStatusSeq != m.StatusSeq || latestStatus != m.Status) {
		return m, nil, nil, errors.New("durable timeline is incomplete relative to snapshot status")
	}
	if m.Cards.Home.Yellow < prevCards.Home.Yellow || m.Cards.Home.Red < prevCards.Home.Red || m.Cards.Away.Yellow < prevCards.Away.Yellow || m.Cards.Away.Red < prevCards.Away.Red {
		return m, nil, nil, errors.New("durable timeline is incomplete relative to snapshot cards")
	}
	return m, members, ids, nil
}

var timelineScript = redis.NewScript(`
if redis.call('EXISTS',KEYS[1])==0 then return {0,{}} end
if redis.call('HGET',KEYS[1],'_timeline_ready')~='1' then return {2,{}} end
local n=tonumber(redis.call('HGET',KEYS[1],'_timeline_count'))
if not n or redis.call('ZCARD',KEYS[2])~=n or redis.call('SCARD',KEYS[3])~=n then return {2,{}} end
return {1,redis.call('ZRANGEBYLEX',KEYS[2],ARGV[1],'+','LIMIT',0,ARGV[2])}
`)

func (s *Store) ListEvents(ctx context.Context, id int64, after int64, limit int) ([]models.TimelineEvent, error) {
	if after < 0 || limit < 0 {
		return nil, errors.New("invalid timeline pagination")
	}
	if limit == 0 {
		limit = 100
	}
	min := "+"
	if after < math.MaxInt64 {
		min = "[" + seqPrefix(after+1)
	}
	raw, err := timelineScript.Run(ctx, s.client, []string{MatchKey(id), EventsKey(id), SeenKey(id)}, min, limit).Slice()
	if err != nil {
		return nil, unavailable(err)
	}
	if len(raw) != 2 {
		return nil, unavailable(errors.New("invalid timeline reply"))
	}
	code, ok := raw[0].(int64)
	if !ok {
		return nil, unavailable(errors.New("invalid timeline status"))
	}
	switch code {
	case 0:
		return nil, contracts.ErrNotFound
	case 2:
		return nil, ErrRecoveryRequired
	case 1:
	default:
		return nil, unavailable(errors.New("unknown timeline status"))
	}
	values, ok := raw[1].([]interface{})
	if !ok {
		return nil, unavailable(errors.New("invalid timeline members"))
	}
	out := make([]models.TimelineEvent, 0, len(values))
	if after == math.MaxInt64 {
		return out, nil
	}
	for _, v := range values {
		str, ok := v.(string)
		if !ok {
			return nil, unavailable(errors.New("invalid timeline member"))
		}
		var e models.TimelineEvent
		if err := json.Unmarshal([]byte(str), &e); err != nil {
			return nil, unavailable(err)
		}
		out = append(out, e)
	}
	return out, nil
}
