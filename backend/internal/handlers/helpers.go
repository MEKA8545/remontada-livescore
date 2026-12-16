package handlers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
)

const (
	defaultListLimit     = 50
	maxListLimit         = 500
	defaultTimelineLimit = 100
	maxTimelineLimit     = 500
	maxTeamNameLen       = 80
)

// parseMatchID parses the {match_id} path value. A non-numeric or non-positive
// ID is a client error, not a missing match.
func parseMatchID(raw string) (int64, error) {
	if raw == "" {
		return 0, errors.New("match_id is required")
	}
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		return 0, errors.New("invalid match_id")
	}
	return id, nil
}

// normalizeStatus validates the ?status= filter and applies the default.
func normalizeStatus(raw string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return "all", nil
	}
	switch s {
	case "all", "live", "scheduled", "finished":
		return s, nil
	default:
		return "", fmt.Errorf("invalid status %q", raw)
	}
}

func parseListQuery(r *http.Request) (models.MatchQuery, error) {
	q := r.URL.Query()

	status, err := normalizeStatus(q.Get("status"))
	if err != nil {
		return models.MatchQuery{}, err
	}

	limit := defaultListLimit
	if s := strings.TrimSpace(q.Get("limit")); s != "" {
		v, err := strconv.Atoi(s)
		if err != nil || v < 1 || v > maxListLimit {
			return models.MatchQuery{}, fmt.Errorf("limit must be between 1 and %d", maxListLimit)
		}
		limit = v
	}

	offset := 0
	if s := strings.TrimSpace(q.Get("offset")); s != "" {
		v, err := strconv.Atoi(s)
		if err != nil || v < 0 {
			return models.MatchQuery{}, errors.New("offset must be >= 0")
		}
		offset = v
	}

	return models.MatchQuery{Status: status, Limit: limit, Offset: offset}, nil
}

func parseTimelineQuery(r *http.Request) (int64, int, error) {
	q := r.URL.Query()

	var afterSeq int64
	if s := strings.TrimSpace(q.Get("after_seq")); s != "" {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil || v < 0 {
			return 0, 0, errors.New("after_seq must be >= 0")
		}
		afterSeq = v
	}

	limit := defaultTimelineLimit
	if s := strings.TrimSpace(q.Get("limit")); s != "" {
		v, err := strconv.Atoi(s)
		if err != nil || v < 1 || v > maxTimelineLimit {
			return 0, 0, fmt.Errorf("limit must be between 1 and %d", maxTimelineLimit)
		}
		limit = v
	}

	return afterSeq, limit, nil
}

// validateCreateMatch enforces the wire validation rules.
func validateCreateMatch(req models.CreateMatchRequest) error {
	if req.MatchID <= 0 {
		return errors.New("match_id must be positive")
	}
	if strings.TrimSpace(req.HomeTeam) == "" {
		return errors.New("home_team is required")
	}
	if strings.TrimSpace(req.AwayTeam) == "" {
		return errors.New("away_team is required")
	}
	if len(req.HomeTeam) > maxTeamNameLen || len(req.AwayTeam) > maxTeamNameLen {
		return fmt.Errorf("team name exceeds %d characters", maxTeamNameLen)
	}
	if strings.TrimSpace(req.StartTime) == "" {
		return errors.New("start_time is required")
	}
	if !isValidISO8601(req.StartTime) {
		return errors.New("start_time must be ISO 8601")
	}
	return nil
}

// isValidISO8601 accepts RFC3339 with timezone or the naive local form
// "2006-01-02T15:04:05" (which the spec says is treated as UTC).
func isValidISO8601(s string) bool {
	if _, err := time.Parse(time.RFC3339, s); err == nil {
		return true
	}
	if _, err := time.Parse("2006-01-02T15:04:05", s); err == nil {
		return true
	}
	return false
}

// matchExists checks existence via the cache first, then the repository.
// If the cache answers cleanly ("no") but the repository is unavailable we
// trust the cache negative so callers receive 404 instead of a spurious 503.
// If the cache is unavailable we surface the repository result directly.
func (h *Handlers) matchExists(ctx context.Context, matchID int64) (bool, error) {
	cacheExists, cacheErr := h.deps.Cache.MatchExists(ctx, matchID)
	if cacheErr == nil && cacheExists {
		return true, nil
	}

	repoExists, repoErr := h.deps.Repository.MatchExists(ctx, matchID)
	if repoErr == nil {
		return repoExists, nil
	}
	if cacheErr == nil {
		return false, nil
	}
	return false, repoErr
}

// sanitizeTimeline removes SCORE_UPDATE snapshots (never part of the timeline)
// and enforces ascending seq order defensively.
func sanitizeTimeline(events []models.TimelineEvent) []models.TimelineEvent {
	out := make([]models.TimelineEvent, 0, len(events))
	for _, e := range events {
		if e.Type == models.ScoreUpdate {
			continue
		}
		out = append(out, e)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out
}
