package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
)

type fakeMatchChecker struct {
	exists bool
	err    error
}

func (f *fakeMatchChecker) MatchExists(
	ctx context.Context,
	matchID int64,
) (bool, error) {
	return f.exists, f.err
}

type fakeSequenceAllocator struct {
	seq int64
	err error
}

func (f *fakeSequenceAllocator) Next(
	ctx context.Context,
	matchID int64,
) (int64, error) {
	return f.seq, f.err
}

type fakePublisher struct {
	events []models.Event
	err    error
}

func (f *fakePublisher) PublishBatch(
	ctx context.Context,
	events []models.Event,
) []error {
	f.events = append(f.events, events...)

	results := make([]error, len(events))

	for i := range results {
		results[i] = f.err
	}

	return results
}

func newTestHandler() (*EventHandler, *fakePublisher) {
	publisher := &fakePublisher{}

	matches := &fakeMatchChecker{
		exists: true,
	}

	sequence := &fakeSequenceAllocator{
		seq: 1,
	}

	handler := NewEventHandler(
		publisher,
		matches,
		sequence,
	)

	return handler, publisher
}

func validEventJSON() string {
	return `{
		"match_id": 10,
		"type": "GOAL",
		"score": "1-0",
		"minute": 25,
		"team": "home"
	}`
}

func TestIngestEventSuccess(t *testing.T) {
	handler, publisher := newTestHandler()

	request := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/events",
		strings.NewReader(validEventJSON()),
	)

	response := httptest.NewRecorder()

	handler.IngestEvent(response, request)

	if response.Code != http.StatusAccepted {
		t.Fatalf(
			"expected status %d, got %d. Body: %s",
			http.StatusAccepted,
			response.Code,
			response.Body.String(),
		)
	}

	if len(publisher.events) != 1 {
		t.Fatalf(
			"expected 1 published event, got %d",
			len(publisher.events),
		)
	}

	if publisher.events[0].Seq == nil {
		t.Fatal("expected sequence to be assigned")
	}
}

func TestIngestEventInvalidJSON(t *testing.T) {
	handler, _ := newTestHandler()

	request := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/events",
		strings.NewReader(`{"match_id":`),
	)

	response := httptest.NewRecorder()

	handler.IngestEvent(response, request)

	if response.Code != http.StatusBadRequest {
		t.Fatalf(
			"expected status 400, got %d",
			response.Code,
		)
	}
}

func TestIngestEventInvalidScore(t *testing.T) {
	handler, _ := newTestHandler()

	body := `{
		"match_id": 10,
		"type": "GOAL",
		"score": "invalid",
		"minute": 25,
		"team": "home"
	}`

	request := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/events",
		strings.NewReader(body),
	)

	response := httptest.NewRecorder()

	handler.IngestEvent(response, request)

	if response.Code != http.StatusBadRequest {
		t.Fatalf(
			"expected status 400, got %d",
			response.Code,
		)
	}
}

func TestIngestEventMatchNotFound(t *testing.T) {
	publisher := &fakePublisher{}

	handler := NewEventHandler(
		publisher,
		&fakeMatchChecker{exists: false},
		&fakeSequenceAllocator{seq: 1},
	)

	request := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/events",
		strings.NewReader(validEventJSON()),
	)

	response := httptest.NewRecorder()

	handler.IngestEvent(response, request)

	if response.Code != http.StatusNotFound {
		t.Fatalf(
			"expected status 404, got %d",
			response.Code,
		)
	}

	if len(publisher.events) != 0 {
		t.Fatal("event should not be published")
	}
}

func TestIngestEventKafkaFailure(t *testing.T) {
	publisher := &fakePublisher{
		err: errors.New("kafka unavailable"),
	}

	handler := NewEventHandler(
		publisher,
		&fakeMatchChecker{exists: true},
		&fakeSequenceAllocator{seq: 1},
	)

	request := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/events",
		strings.NewReader(validEventJSON()),
	)

	response := httptest.NewRecorder()

	handler.IngestEvent(response, request)

	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf(
			"expected status 503, got %d",
			response.Code,
		)
	}
}

func TestIngestEventLegacyDefaults(t *testing.T) {
	handler, publisher := newTestHandler()

	body := `{
		"match_id": 10,
		"score": "0-0"
	}`

	request := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/events",
		strings.NewReader(body),
	)

	response := httptest.NewRecorder()

	handler.IngestEvent(response, request)

	if response.Code != http.StatusAccepted {
		t.Fatalf(
			"expected status 202, got %d. Body: %s",
			response.Code,
			response.Body.String(),
		)
	}

	event := publisher.events[0]

	if event.Type != models.ScoreUpdate {
		t.Fatalf(
			"expected default type SCORE_UPDATE, got %s",
			event.Type,
		)
	}

	if event.Minute == nil || *event.Minute != 0 {
		t.Fatal("expected default minute to be 0")
	}

	if event.TS == "" {
		t.Fatal("expected default timestamp")
	}
}

func TestIngestEventSequenceFailure(t *testing.T) {
	handler := NewEventHandler(
		&fakePublisher{},
		&fakeMatchChecker{exists: true},
		&fakeSequenceAllocator{
			err: errors.New("sequence unavailable"),
		},
	)

	request := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/events",
		strings.NewReader(validEventJSON()),
	)

	response := httptest.NewRecorder()

	handler.IngestEvent(response, request)

	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf(
			"expected status 503, got %d",
			response.Code,
		)
	}
}

func TestIngestBatchPartialSuccess(t *testing.T) {
	handler, publisher := newTestHandler()

	body := `{
		"events": [
			{
				"match_id": 10,
				"type": "GOAL",
				"score": "1-0",
				"minute": 25,
				"team": "home"
			},
			{
				"match_id": 10,
				"type": "GOAL",
				"score": "wrong",
				"minute": 30,
				"team": "home"
			}
		]
	}`

	request := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/events/batch",
		strings.NewReader(body),
	)

	response := httptest.NewRecorder()

	handler.IngestBatch(response, request)

	if response.Code != http.StatusAccepted {
		t.Fatalf(
			"expected status 202, got %d",
			response.Code,
		)
	}

	var result models.BatchResponse

	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}

	if result.Accepted != 1 {
		t.Fatalf("expected 1 accepted, got %d", result.Accepted)
	}

	if result.Rejected != 1 {
		t.Fatalf("expected 1 rejected, got %d", result.Rejected)
	}

	if len(publisher.events) != 1 {
		t.Fatalf(
			"expected 1 published event, got %d",
			len(publisher.events),
		)
	}
}

func TestIngestBatchTooLarge(t *testing.T) {
	handler, _ := newTestHandler()

	events := make([]models.Event, 5001)

	body, err := json.Marshal(models.BatchRequest{
		Events: events,
	})

	if err != nil {
		t.Fatal(err)
	}

	request := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/events/batch",
		strings.NewReader(string(body)),
	)

	response := httptest.NewRecorder()

	handler.IngestBatch(response, request)

	if response.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf(
			"expected status 413, got %d",
			response.Code,
		)
	}
}

func TestIngestBatchKafkaFailure(t *testing.T) {
	publisher := &fakePublisher{
		err: errors.New("kafka unavailable"),
	}

	handler := NewEventHandler(
		publisher,
		&fakeMatchChecker{exists: true},
		&fakeSequenceAllocator{seq: 1},
	)

	body := `{
		"events": [
			{
				"match_id": 10,
				"type": "GOAL",
				"score": "1-0",
				"minute": 25,
				"team": "home"
			}
		]
	}`

	request := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/events/batch",
		strings.NewReader(body),
	)

	response := httptest.NewRecorder()

	handler.IngestBatch(response, request)

	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf(
			"expected status 503, got %d",
			response.Code,
		)
	}
}
