// Package processor applies normalized events atomically using server-side Lua.
package processor

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/cache"
	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	"github.com/redis/go-redis/v9"
)

//go:embed apply_event.lua
var applyLua string
var applyScript = redis.NewScript(applyLua)

type Processor struct{ client *redis.Client }

func New(client *redis.Client) *Processor { return &Processor{client: client} }

var _ contracts.EventProcessor = (*Processor)(nil)

// Apply requires a normalized event. The consumer must arrange recovery if
// ErrRecoveryRequired or ErrNotFound is returned, then retry the same event.
func (p *Processor) Apply(ctx context.Context, e models.NormalizedEvent) (models.ApplyResult, error) {
	var out models.ApplyResult
	if err := cache.ValidateEvent(e); err != nil {
		return out, err
	}
	member := ""
	if e.Type != models.ScoreUpdate {
		if e.EventID == "" {
			e.EventID = fmt.Sprintf("legacy:%d:%d", e.MatchID, e.Seq)
		}
		var err error
		member, err = cache.TimelineMember(models.TimelineEvent{EventID: e.EventID, Seq: e.Seq, Type: e.Type, Minute: e.Minute, Score: e.Score, Team: e.Team, Player: e.Player, Reason: e.Reason, TS: e.TS})
		if err != nil {
			return out, err
		}
	}
	values, err := applyScript.Run(ctx, p.client, cache.Keys(e.MatchID), strconv.FormatInt(e.MatchID, 10), string(e.Type), strconv.FormatInt(e.Seq, 10), e.Score, e.Minute, e.EventID, e.Team, e.Reason, member, cache.FormatTime(time.Now()), string(cache.StatusFor(e.Type))).Slice()
	if err != nil {
		return out, fmt.Errorf("%w: apply event: %v", contracts.ErrUnavailable, err)
	}
	if len(values) != 5 {
		return out, badReply()
	}
	code, ok := values[0].(int64)
	if !ok {
		return out, badReply()
	}
	switch code {
	case 0:
		return out, contracts.ErrNotFound
	case 3:
		return out, cache.ErrRecoveryRequired
	case 1, 2:
	default:
		return out, badReply()
	}
	flags := make([]int64, 3)
	for i := range flags {
		v, ok := values[i+1].(int64)
		if !ok || (v != 0 && v != 1) {
			return out, badReply()
		}
		flags[i] = v
	}
	fields, ok := values[4].([]interface{})
	if !ok || len(fields)%2 != 0 {
		return out, badReply()
	}
	h := make(map[string]string, len(fields)/2)
	for i := 0; i < len(fields); i += 2 {
		k, ok1 := fields[i].(string)
		v, ok2 := fields[i+1].(string)
		if !ok1 || !ok2 {
			return out, badReply()
		}
		h[k] = v
	}
	state, err := cache.DecodeState(e.MatchID, h)
	if err != nil {
		return out, err
	}
	return models.ApplyResult{State: state, Duplicate: code == 2, Stale: flags[0] == 1, TimelineAdded: flags[1] == 1, StateChanged: flags[2] == 1}, nil
}
func badReply() error {
	return fmt.Errorf("%w: %v", contracts.ErrUnavailable, errors.New("invalid event script response"))
}
