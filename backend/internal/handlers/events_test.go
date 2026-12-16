package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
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
	events          []models.Event
	err             error
	resultOverride  []error
	overrideResults bool
}

func (f *fakePublisher) PublishBatch(
	ctx context.Context,
	events []models.Event,
) []error {
	f.events = append(f.events, events...)

	if f.overrideResults {
		return f.resultOverride
	}

	results := make([]error, len(events))

	for i := range results {
		results[i] = f.err
	}

	return results
}

func newTestHandler() (*EventHandler, *fakePublisher) {
	publisher := &fakePublisher{}

	handler := NewEventHandler(
		publisher,
		&fakeMatchChecker{exists: true},
		&fakeSequenceAllocator{seq: 1},
	)

	return handler, publisher
}

func validEventJSON() string {
	return `{
		"match_id": 10,
		"type": "GOAL",
		"score": "1-0",
		"minute": 25,
		"team": "home",
		"player": "Player One"
	}`
}

func jsonNumber(value int64) string {
	return strconv.FormatInt(value, 10)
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
		t.Fatalf("expected 1 published event, got %d", len(publisher.events))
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
		t.Fatalf("expected status 400, got %d", response.Code)
	}
}

func TestIngestEventInvalidScore(t *testing.T) {
	handler, _ := newTestHandler()

	body := `{
		"match_id": 10,
		"type": "GOAL",
		"score": "invalid",
		"minute": 25,
		"team": "home",
		"player": "Player One"
	}`

	request := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/events",
		strings.NewReader(body),
	)

	response := httptest.NewRecorder()

	handler.IngestEvent(response, request)

	if response.Code != http.StatusBadRequest {
		t.Fatalf("expected status 400, got %d", response.Code)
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
		t.Fatalf("expected status 404, got %d", response.Code)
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
		t.Fatalf("expected status 503, got %d", response.Code)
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

	if len(publisher.events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(publisher.events))
	}

	event := publisher.events[0]

	if event.Type != models.ScoreUpdate {
		t.Fatalf("expected SCORE_UPDATE, got %s", event.Type)
	}

	if event.Minute == nil || *event.Minute != 0 {
		t.Fatal("expected default minute to be 0")
	}

	if event.TS == "" {
		t.Fatal("expected default timestamp")
	}

	if event.Seq == nil || *event.Seq != 1 {
		t.Fatal("expected sequence to be assigned")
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
		t.Fatalf("expected status 503, got %d", response.Code)
	}
}

func TestIngestEventRejectsNonPositiveSequence(t *testing.T) {
	tests := []struct {
		name string
		seq  int64
	}{
		{name: "zero sequence", seq: 0},
		{name: "negative sequence", seq: -1},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			handler, publisher := newTestHandler()

			body := `{
				"match_id": 10,
				"type": "GOAL",
				"score": "1-0",
				"minute": 25,
				"seq": ` + jsonNumber(test.seq) + `,
				"team": "home",
				"player": "Player One"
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
					"expected status 400, got %d. Body: %s",
					response.Code,
					response.Body.String(),
				)
			}

			if len(publisher.events) != 0 {
				t.Fatal("invalid sequence event should not be published")
			}
		})
	}
}

func TestIngestEventRequiresPlayerForGoal(t *testing.T) {
	handler, publisher := newTestHandler()

	body := `{
		"match_id": 10,
		"type": "GOAL",
		"score": "1-0",
		"minute": 25,
		"team": "home",
		"player": "   "
	}`

	request := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/events",
		strings.NewReader(body),
	)

	response := httptest.NewRecorder()

	handler.IngestEvent(response, request)

	if response.Code != http.StatusBadRequest {
		t.Fatalf("expected status 400, got %d", response.Code)
	}

	if len(publisher.events) != 0 {
		t.Fatal("event without player should not be published")
	}
}

func TestIngestEventAcceptsRFC3339NanoTimestamp(t *testing.T) {
	handler, publisher := newTestHandler()

	body := `{
		"match_id": 10,
		"type": "GOAL",
		"score": "1-0",
		"minute": 25,
		"team": "home",
		"player": "Player One",
		"ts": "2026-12-16T02:23:40.123456789Z"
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

	if len(publisher.events) != 1 {
		t.Fatalf("expected 1 published event, got %d", len(publisher.events))
	}
}

func TestIngestEventRejectsPublisherResultCountMismatch(t *testing.T) {
	publisher := &fakePublisher{
		overrideResults: true,
		resultOverride:  []error{},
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
		t.Fatalf("expected status 503, got %d", response.Code)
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
				"team": "home",
				"player": "Player One"
			},
			{
				"match_id": 10,
				"type": "GOAL",
				"score": "wrong",
				"minute": 30,
				"team": "home",
				"player": "Player Two"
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
		t.Fatalf("expected status 202, got %d", response.Code)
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
		t.Fatalf("expected 1 published event, got %d", len(publisher.events))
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
		t.Fatalf("expected status 413, got %d", response.Code)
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
				"team": "home",
				"player": "Player One"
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
		t.Fatalf("expected status 503, got %d", response.Code)
	}
}

func TestIngestBatchRejectsPublisherResultCountMismatch(t *testing.T) {
	publisher := &fakePublisher{
		overrideResults: true,
		resultOverride:  []error{nil, nil},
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
				"team": "home",
				"player": "Player One"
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
		t.Fatalf("expected status 503, got %d", response.Code)
	}

	var result models.BatchResponse

	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}

	if result.Accepted != 0 {
		t.Fatalf("expected 0 accepted, got %d", result.Accepted)
	}

	if result.Rejected != 1 {
		t.Fatalf("expected 1 rejected, got %d", result.Rejected)
	}
}

func TestIngestEventRequestBodyTooLarge(t *testing.T) {
	handler, _ := newTestHandler()

	body := strings.Repeat(" ", (10<<20)+1)

	request := httptest.NewRequest(
		http.MethodPost,
		"/api/v1/events",
		strings.NewReader(body),
	)

	response := httptest.NewRecorder()

	handler.IngestEvent(response, request)

	if response.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected status 413, got %d", response.Code)
	}
}
