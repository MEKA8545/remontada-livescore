package handlers

import (
	"context"
	"fmt"
	"sync"
)

// --- MOCK REPOSITORY (Fake Database) ---
type MockRepository struct {
	mu      sync.RWMutex
	matches map[int64]MatchView
}

func NewMockRepository() *MockRepository {
	return &MockRepository{
		matches: make(map[int64]MatchView),
	}
}

func (m *MockRepository) CreateMatch(ctx context.Context, id int64, home, away, startTime string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.matches[id]; exists {
		return fmt.Errorf("exists")
	}
	m.matches[id] = MatchView{
		ScoreView: ScoreView{
			MatchID: id, HomeTeam: home, AwayTeam: away, Score: "0-0", Minute: 0, Status: "SCHEDULED",
		},
		StartTime: startTime,
	}
	return nil
}

func (m *MockRepository) ListMatches(ctx context.Context, status string, limit, offset int) ([]MatchView, int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var result []MatchView
	for _, match := range m.matches {
		result = append(result, match)
	}
	return result, len(result), nil
}

func (m *MockRepository) GetMatch(ctx context.Context, id int64) (*MatchView, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	match, ok := m.matches[id]
	if !ok {
		return nil, fmt.Errorf("not found")
	}
	return &match, nil
}

func (m *MockRepository) GetScore(ctx context.Context, id int64) (*ScoreView, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	match, ok := m.matches[id]
	if !ok {
		return nil, fmt.Errorf("not found")
	}
	return &match.ScoreView, nil
}

func (m *MockRepository) GetEvents(ctx context.Context, id int64, afterSeq int64, limit int) ([]Event, error) {
	// Just return some fake events for testing
	return []Event{
		{EventID: "a1-1001-1", MatchID: id, Seq: 1, Type: "KICKOFF", Minute: 0, Score: "0-0"},
		{EventID: "a1-1001-14", MatchID: id, Seq: 14, Type: "GOAL", Minute: 12, Score: "1-0", Team: "home", Player: "R. Silva"},
	}, nil
}

// --- MOCK CACHE (Fake Redis) ---
type MockCache struct {
	mu    sync.RWMutex
	cache map[int64]ScoreView
}

func NewMockCache() *MockCache {
	return &MockCache{cache: make(map[int64]ScoreView)}
}

func (c *MockCache) GetScore(ctx context.Context, id int64) (*ScoreView, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	score, ok := c.cache[id]
	if !ok {
		return nil, fmt.Errorf("cache miss")
	}
	return &score, nil
}

func (c *MockCache) SetScore(ctx context.Context, id int64, score *ScoreView) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cache[id] = *score
	return nil
}

func (c *MockCache) GetStats(ctx context.Context) (*Stats, error) {
	// Return the exact JSON structure required by your spec
	return &Stats{
		EventsReceived: 673165, EventsApplied: 660000, EventsDuplicate: 0,
		EventsStale: 13165, EventsRejected: 0, EventsPerSec: 99874,
		Requests: 1574, Matches: 8, UptimeSec: 13.3,
	}, nil
}

// --- MOCK KAFKA (Fake Publisher) ---
type MockKafka struct{}

func NewMockKafka() *MockKafka { return &MockKafka{} }

func (k *MockKafka) PublishEvent(ctx context.Context, event Event) error {
	// In reality, this pushes to Kafka. Here, we just print to the terminal.
	fmt.Printf("[KAFKA MOCK] Published event: %s for match %d\n", event.Type, event.MatchID)
	return nil
}
