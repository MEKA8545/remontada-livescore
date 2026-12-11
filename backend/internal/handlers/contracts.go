package handlers

import "context"

type MatchRepository interface {
	CreateMatch(ctx context.Context, id int64, home, away, startTime string) error
	ListMatches(ctx context.Context, status string, limit, offset int) ([]MatchView, int, error)
	GetMatch(ctx context.Context, id int64) (*MatchView, error)
	GetScore(ctx context.Context, id int64) (*ScoreView, error) // DB fallback
	GetEvents(ctx context.Context, id int64, afterSeq int64, limit int) ([]Event, error)
}

type MatchCache interface {
	GetScore(ctx context.Context, id int64) (*ScoreView, error)
	SetScore(ctx context.Context, id int64, score *ScoreView) error
	GetStats(ctx context.Context) (*Stats, error)
}

type EventPublisher interface {
	PublishEvent(ctx context.Context, event Event) error
	// PublishBatch(ctx context.Context, events []Event) error
}
