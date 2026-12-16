package models

import "time"

type Status string

const (
	Scheduled Status = "SCHEDULED"
	Live      Status = "LIVE"
	HalfTime  Status = "HALF_TIME"
	Finished  Status = "FINISHED"
)

type CreateMatchRequest struct {
	MatchID   int64  `json:"match_id"`
	HomeTeam  string `json:"home_team"`
	AwayTeam  string `json:"away_team"`
	StartTime string `json:"start_time"`
}

type ScoreView struct {
	MatchID  int64  `json:"match_id"`
	HomeTeam string `json:"home_team"`
	AwayTeam string `json:"away_team"`
	Score    string `json:"score"`
	Minute   int    `json:"minute"`
	Status   Status `json:"status"`
}

type CardCount struct {
	Yellow int `json:"yellow"`
	Red    int `json:"red"`
}

type Cards struct {
	Home CardCount `json:"home"`
	Away CardCount `json:"away"`
}

type MatchView struct {
	ScoreView
	StartTime string `json:"start_time"`
	Cards     Cards  `json:"cards"`
	UpdatedAt string `json:"updated_at"`
}

// Internal snapshot, not the public MatchView JSON.
type MatchState struct {
	MatchView
	LastSeq   int64 `json:"last_seq"`
	StatusSeq int64 `json:"status_seq"`
	// FinishedAt is the Redis server time of the transition to FINISHED.
	FinishedAt time.Time `json:"-"`
}

type MatchQuery struct {
	Status string
	Limit  int
	Offset int
}
