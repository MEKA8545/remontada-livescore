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

	if response.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected status 422, got %d", response.Code)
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

			if response.Code != http.StatusUnprocessableEntity {
				t.Fatalf(
					"expected status 422, got %d. Body: %s",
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

	if response.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected status 422, got %d", response.Code)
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

func TestIngestEventValidationContract(t *testing.T) {
	valid := validEventJSON()
	tests := []struct {
		name       string
		body       string
		wantStatus int
		wantCode   string
	}{
		{
			name:       "bad match id",
			body:       strings.Replace(valid, `"match_id": 10`, `"match_id": 0`, 1),
			wantStatus: http.StatusBadRequest,
			wantCode:   "VALIDATION_ERROR",
		},
		{
			name:       "bad event type",
			body:       strings.Replace(valid, `"type": "GOAL"`, `"type": "UNKNOWN"`, 1),
			wantStatus: http.StatusUnprocessableEntity,
			wantCode:   "INVALID_EVENT",
		},
		{
			name:       "bad score",
			body:       strings.Replace(valid, `"score": "1-0"`, `"score": "wrong"`, 1),
			wantStatus: http.StatusUnprocessableEntity,
			wantCode:   "INVALID_SCORE",
		},
		{
			name:       "bad minute",
			body:       strings.Replace(valid, `"minute": 25`, `"minute": 151`, 1),
			wantStatus: http.StatusUnprocessableEntity,
			wantCode:   "INVALID_MINUTE",
		},
		{
			name:       "bad team",
			body:       strings.Replace(valid, `"team": "home"`, `"team": "neither"`, 1),
			wantStatus: http.StatusUnprocessableEntity,
			wantCode:   "INVALID_TEAM",
		},
		{
			name:       "bad sequence",
			body:       strings.Replace(valid, `"player": "Player One"`, `"player": "Player One", "seq": 0`, 1),
			wantStatus: http.StatusUnprocessableEntity,
			wantCode:   "INVALID_SEQ",
		},
		{
			name:       "missing player",
			body:       strings.Replace(valid, `"player": "Player One"`, `"player": "   "`, 1),
			wantStatus: http.StatusUnprocessableEntity,
			wantCode:   "INVALID_EVENT",
		},
		{
			name:       "bad timestamp",
			body:       strings.Replace(valid, `"player": "Player One"`, `"player": "Player One", "ts": "yesterday"`, 1),
			wantStatus: http.StatusUnprocessableEntity,
			wantCode:   "INVALID_EVENT",
		},
		{
			name:       "malformed json",
			body:       `{"match_id":`,
			wantStatus: http.StatusBadRequest,
			wantCode:   "INVALID_JSON",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, publisher := newTestHandler()
			request := httptest.NewRequest(http.MethodPost, "/api/v1/events", strings.NewReader(tt.body))
			response := httptest.NewRecorder()
			handler.IngestEvent(response, request)

			if response.Code != tt.wantStatus {
				t.Fatalf("expected HTTP %d, got %d; body: %s", tt.wantStatus, response.Code, response.Body.String())
			}
			var apiError struct {
				Status string `json:"status"`
				Code   string `json:"code"`
			}
			if err := json.Unmarshal(response.Body.Bytes(), &apiError); err != nil {
				t.Fatal(err)
			}
			if apiError.Status != "error" || apiError.Code != tt.wantCode {
				t.Fatalf("expected status=error code=%s, got %+v", tt.wantCode, apiError)
			}
			if len(publisher.events) != 0 {
				t.Fatal("invalid event must not be published")
			}
		})
	}
}

func TestIngestBatchUsesCanonicalSequenceErrorCode(t *testing.T) {
	handler, publisher := newTestHandler()
	body := `{
		"events": [{
			"match_id": 10,
			"type": "GOAL",
			"score": "1-0",
			"minute": 25,
			"seq": 0,
			"team": "home",
			"player": "Player One"
		}]
	}`
	request := httptest.NewRequest(http.MethodPost, "/api/v1/events/batch", strings.NewReader(body))
	response := httptest.NewRecorder()
	handler.IngestBatch(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("expected HTTP 400 for all-rejected batch, got %d", response.Code)
	}
	var result models.BatchResponse
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Accepted != 0 || result.Rejected != 1 || len(result.Errors) != 1 || result.Errors[0].Code != "INVALID_SEQ" {
		t.Fatalf("expected one rejection with INVALID_SEQ, got %+v", result)
	}
	if len(publisher.events) != 0 {
		t.Fatal("invalid batch entry must not be published")
	}
}
