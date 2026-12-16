package handlers

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	"github.com/MEKA8545/remontada-livescore/backend/internal/cache"
	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	"github.com/MEKA8545/remontada-livescore/backend/internal/server"
)

// ScoreReader and ScoreCache deliberately accept only the methods this route
// needs. Existing MatchRepository and MatchCache satisfy these interfaces.
type ScoreReader interface {
	GetMatch(context.Context, int64) (models.MatchState, error)
}
type ScoreCache interface {
	ScoreReader
	RestoreMatch(context.Context, models.MatchState) error
}
type scoreSnapshotRestorer interface {
	RestoreScoreSnapshot(context.Context, models.MatchState) error
}
type fullRestorer interface {
	RestoreWithEvents(context.Context, cache.Recovery) error
}

func NewScoreHandler(c ScoreCache, db ScoreReader) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseInt(r.PathValue("match_id"), 10, 64)
		if err != nil || id <= 0 {
			server.WriteError(w, 400, "VALIDATION_ERROR", "invalid match_id")
			return
		}
		ctx := r.Context()
		state, err := c.GetMatch(ctx, id)
		if err == nil {
			server.WriteJSON(w, 200, state.ScoreView)
			return
		}
		if !errors.Is(err, contracts.ErrNotFound) {
			server.WriteError(w, 503, "UNAVAILABLE", "redis unavailable")
			return
		}
		// Prefer a coherent recovery containing both sequence counters and timeline.
		loader, hasLoader := db.(cache.RecoveryLoader)
		restorer, hasRestorer := c.(fullRestorer)
		if hasLoader && hasRestorer {
			var recovery cache.Recovery
			recovery, err = loader.LoadMatchRecovery(ctx, id)
			if err == nil {
				state, err = cache.RecoveredState(recovery)
				if err == nil {
					err = restorer.RestoreWithEvents(ctx, recovery)
				}
			}
		} else {
			state, err = db.GetMatch(ctx, id)
			if err == nil {
				if snapshot, ok := c.(scoreSnapshotRestorer); ok {
					err = snapshot.RestoreScoreSnapshot(ctx, state)
				} else {
					err = c.RestoreMatch(ctx, state)
				}
			}
		}
		if err != nil {
			if errors.Is(err, contracts.ErrNotFound) {
				server.WriteError(w, 404, "MATCH_NOT_FOUND", "match not found")
			} else {
				server.WriteError(w, 503, "UNAVAILABLE", "match recovery unavailable")
			}
			return
		}
		// A concurrent consumer may have inserted a newer snapshot while DB was read.
		// Always read back; expired finished matches intentionally remain uncached.
		fresh, err := c.GetMatch(ctx, id)
		if err == nil {
			state = fresh
		} else if !errors.Is(err, contracts.ErrNotFound) || state.Status != models.Finished {
			server.WriteError(w, 503, "UNAVAILABLE", "cache repopulation unavailable")
			return
		}
		server.WriteJSON(w, 200, state.ScoreView)
	})
}
