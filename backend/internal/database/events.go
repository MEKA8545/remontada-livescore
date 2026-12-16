package database

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	"github.com/jackc/pgx/v5"
)

func (s *Store) SaveEvent(ctx context.Context, e models.NormalizedEvent) error {
	if e.Type == models.ScoreUpdate {
		return nil
	}
	ts, err := parseTime(e.TS)
	if err != nil {
		return err
	}
	if e.EventID == "" {

		e.EventID = fmt.Sprintf("legacy:%d:%d", e.MatchID, e.Seq)
	}
	_, err = s.pool.Exec(ctx, `
		INSERT INTO match_events (event_id, match_id, seq, type, minute, team, player, reason, score, ts)
		VALUES ($1, $2, $3, $4, $5, NULLIF($6, ''), NULLIF($7, ''), NULLIF($8, ''), $9, $10)
		ON CONFLICT (event_id) DO NOTHING`,
		e.EventID, e.MatchID, e.Seq, string(e.Type), e.Minute, e.Team, e.Player, e.Reason, e.Score, ts)
	if pgCode(err) == "23503" {
		return contracts.ErrNotFound
	}
	return wrap(err)
}

func (s *Store) SaveSnapshot(ctx context.Context, m models.MatchState) error {
	updated := time.Now().UTC()
	if m.UpdatedAt != "" {
		t, err := parseTime(m.UpdatedAt)
		if err != nil {
			return err
		}
		updated = t
	}

	var finishedAt *time.Time
	if !m.FinishedAt.IsZero() {
		finished := m.FinishedAt.UTC()
		finishedAt = &finished
	}

	tag, err := s.pool.Exec(ctx, `
		UPDATE matches SET
			score       = CASE WHEN $2::bigint > last_seq THEN $3 ELSE score END,
			minute      = CASE WHEN $2::bigint > last_seq THEN $4::smallint ELSE minute END,
			last_seq    = GREATEST(last_seq, $2::bigint),
			status      = CASE WHEN $5::bigint > status_seq THEN $6 ELSE status END,
			finished_at = CASE
				WHEN $5::bigint > status_seq AND $6::text = 'FINISHED' THEN COALESCE($12::timestamptz, finished_at, now())
				WHEN $5::bigint > status_seq THEN NULL
				ELSE finished_at END,
			status_seq  = GREATEST(status_seq, $5::bigint),
			yellow_home = GREATEST(yellow_home, $7::smallint),
			red_home    = GREATEST(red_home, $8::smallint),
			yellow_away = GREATEST(yellow_away, $9::smallint),
			red_away    = GREATEST(red_away, $10::smallint),
			updated_at  = GREATEST(updated_at, $11::timestamptz)
		WHERE match_id = $1`,
		m.MatchID, m.LastSeq, m.Score, m.Minute, m.StatusSeq, string(m.Status),
		m.Cards.Home.Yellow, m.Cards.Home.Red, m.Cards.Away.Yellow, m.Cards.Away.Red, updated, finishedAt)
	if err != nil {
		return wrap(err)
	}
	if tag.RowsAffected() == 0 {
		return contracts.ErrNotFound
	}
	return nil
}

const eventColumns = `event_id, seq, type, minute, COALESCE(team, ''), COALESCE(player, ''),
	COALESCE(reason, ''), score, ts`

func collectEvents(rows pgx.Rows) ([]models.TimelineEvent, error) {
	defer rows.Close()
	out := []models.TimelineEvent{}
	for rows.Next() {
		var e models.TimelineEvent
		var ts time.Time
		if err := rows.Scan(&e.EventID, &e.Seq, &e.Type, &e.Minute, &e.Team, &e.Player,
			&e.Reason, &e.Score, &ts); err != nil {
			return nil, wrap(err)
		}
		e.TS = ts.UTC().Format(time.RFC3339Nano)
		out = append(out, e)
	}
	return out, wrap(rows.Err())
}

func (s *Store) ListEvents(ctx context.Context, matchID, afterSeq int64, limit int) ([]models.TimelineEvent, error) {
	if afterSeq < 0 || limit < 0 || limit > math.MaxInt32 {
		return nil, fmt.Errorf("invalid timeline pagination")
	}
	if limit == 0 {
		limit = 100
	}
	exists, err := s.MatchExists(ctx, matchID)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, contracts.ErrNotFound
	}
	rows, err := s.pool.Query(ctx, `SELECT `+eventColumns+` FROM match_events
		WHERE match_id = $1 AND seq > $2 ORDER BY seq, event_id LIMIT $3`, matchID, afterSeq, limit)
	if err != nil {
		return nil, wrap(err)
	}
	return collectEvents(rows)
}

type Recovery struct {
	State      models.MatchState
	Events     []models.TimelineEvent
	FinishedAt time.Time
}

func (s *Store) LoadRecovery(ctx context.Context, id int64) (Recovery, error) {
	var r Recovery
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return r, wrap(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	r.State, err = scanMatch(tx.QueryRow(ctx,
		`SELECT `+matchColumns+` FROM matches WHERE match_id = $1`, id))
	if err != nil {
		return r, err
	}
	r.FinishedAt = r.State.FinishedAt
	rows, err := tx.Query(ctx, `SELECT `+eventColumns+` FROM match_events
		WHERE match_id = $1 ORDER BY seq, event_id`, id)
	if err != nil {
		return r, wrap(err)
	}
	r.Events, err = collectEvents(rows)
	return r, err
}
