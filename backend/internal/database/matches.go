package database

import (
	"context"
	"fmt"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	"github.com/jackc/pgx/v5"
)

const startLayout = "2006-01-02T15:04:05"

func parseTime(v string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
		return t.UTC(), nil
	}
	t, err := time.Parse(startLayout, v)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: invalid time %q", ErrRejected, v)
	}
	return t.UTC(), nil
}

func (s *Store) CreateMatch(ctx context.Context, m models.MatchState) error {
	start, err := parseTime(m.StartTime)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx,
		`INSERT INTO matches (match_id, home_team, away_team, start_time) VALUES ($1, $2, $3, $4)`,
		m.MatchID, m.HomeTeam, m.AwayTeam, start)
	if pgCode(err) == "23505" {
		return contracts.ErrAlreadyExists
	}
	return wrap(err)
}

const matchColumns = `match_id, home_team, away_team, start_time, score, minute, status,
	yellow_home, red_home, yellow_away, red_away, updated_at, last_seq, status_seq, finished_at`

func scanMatch(row pgx.Row) (models.MatchState, error) {
	var m models.MatchState
	var start, updated time.Time
	var finished *time.Time
	dest := []any{&m.MatchID, &m.HomeTeam, &m.AwayTeam, &start, &m.Score, &m.Minute, &m.Status,
		&m.Cards.Home.Yellow, &m.Cards.Home.Red, &m.Cards.Away.Yellow, &m.Cards.Away.Red,
		&updated, &m.LastSeq, &m.StatusSeq, &finished}
	if err := row.Scan(dest...); err != nil {
		return models.MatchState{}, wrap(err)
	}
	m.StartTime = start.UTC().Format(startLayout)
	m.UpdatedAt = updated.UTC().Format(time.RFC3339Nano)
	if finished != nil {
		m.FinishedAt = finished.UTC()
	}
	return m, nil
}

func (s *Store) GetMatch(ctx context.Context, id int64) (models.MatchState, error) {
	return scanMatch(s.pool.QueryRow(ctx, `SELECT `+matchColumns+` FROM matches WHERE match_id = $1`, id))
}

func (s *Store) MatchExists(ctx context.Context, id int64) (bool, error) {
	var ok bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM matches WHERE match_id = $1)`, id).Scan(&ok)
	return ok, wrap(err)
}

func (s *Store) ListMatches(ctx context.Context, q models.MatchQuery) ([]models.MatchView, int, error) {
	where := ""
	switch q.Status {
	case "", "all":
	case "live":
		where = ` WHERE status IN ('LIVE', 'HALF_TIME')`
	case "scheduled":
		where = ` WHERE status = 'SCHEDULED'`
	case "finished":
		where = ` WHERE status = 'FINISHED'`
	default:
		return nil, 0, fmt.Errorf("invalid status filter %q", q.Status)
	}
	if q.Limit == 0 {
		q.Limit = 50
	}
	if q.Limit < 1 || q.Limit > 500 || q.Offset < 0 {
		return nil, 0, fmt.Errorf("invalid pagination")
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, 0, wrap(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var total int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM matches`+where).Scan(&total); err != nil {
		return nil, 0, wrap(err)
	}
	rows, err := tx.Query(ctx, `SELECT `+matchColumns+` FROM matches`+where+
		` ORDER BY match_id LIMIT $1 OFFSET $2`, q.Limit, q.Offset)
	if err != nil {
		return nil, 0, wrap(err)
	}
	defer rows.Close()

	out := []models.MatchView{}
	for rows.Next() {
		m, err := scanMatch(rows)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, m.MatchView)
	}
	return out, total, wrap(rows.Err())
}
