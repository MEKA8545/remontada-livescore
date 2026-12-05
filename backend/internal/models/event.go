package models

type EventType string

const (
	Kickoff EventType = "KICKOFF"
	Goal EventType = "GOAL"
	YellowCard EventType = "YELLOW_CARD"
	RedCard EventType = "RED_CARD"
	HalfTimeEvent EventType = "HALF_TIME"
	SecondHalf EventType = "SECOND_HALF"
	FullTime EventType = "FULL_TIME"
	ScoreUpdate EventType = "SCORE_UPDATE"
)

// Wire input; pointers distinguish omitted fields from zero.
type Event struct {
	MatchID int64 `json:"match_id"`
	Type EventType `json:"type,omitempty"`
	Score string `json:"score"`
	Minute *int `json:"minute"`
	Seq *int64 `json:"seq,omitempty"`
	EventID string `json:"event_id,omitempty"`
	Team string `json:"team,omitempty"`
	Player string `json:"player,omitempty"`
	Reason string `json:"reason,omitempty"`
	TS string `json:"ts,omitempty"`
}

type BatchRequest struct {
	Events []Event `json:"events"`
}

// NormalizedEvent is the internal event passed to processing after
// validation and any required legacy defaults. Convert to Event for Kafka wire JSON.
type NormalizedEvent struct {
	MatchID int64 `json:"match_id"`
	Type EventType `json:"type"`
	Score string `json:"score"`
	Minute int `json:"minute"`
	Seq int64 `json:"seq"`
	EventID string `json:"event_id,omitempty"`
	Team string `json:"team,omitempty"`
	Player string `json:"player,omitempty"`
	Reason string `json:"reason,omitempty"`
	TS string `json:"ts"`
}

// Timeline events belong to the enclosing match. Do not emit extra internal fields.
type TimelineEvent struct {
	EventID string `json:"event_id"`
	Seq int64 `json:"seq"`
	Type EventType `json:"type"`
	Minute int `json:"minute"`
	Score string `json:"score"`
	Team string `json:"team,omitempty"`
	Player string `json:"player,omitempty"`
	Reason string `json:"reason,omitempty"`
	TS string `json:"ts"`
}

type ApplyResult struct {
	State MatchState
	Duplicate bool
	Stale bool
	TimelineAdded bool
	StateChanged bool
}
