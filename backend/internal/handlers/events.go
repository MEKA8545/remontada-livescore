package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	"github.com/MEKA8545/remontada-livescore/backend/internal/server"
)

type MatchChecker interface {
	MatchExists(context.Context, int64) (bool, error)
}

type SequenceAllocator interface {
	Next(ctx context.Context, matchID int64) (int64, error)
}

type EventHandler struct {
	publisher contracts.EventPublisher
	matches   MatchChecker
	sequence  SequenceAllocator
}

func NewEventHandler(
	publisher contracts.EventPublisher,
	matches MatchChecker,
	sequence SequenceAllocator,
) *EventHandler {
	return &EventHandler{
		publisher: publisher,
		matches:   matches,
		sequence:  sequence,
	}
}

var scorePattern = regexp.MustCompile(`^[0-9]{1,2}-[0-9]{1,2}$`)

func validateEvent(event models.Event) string {
	if event.MatchID <= 0 {
		return "VALIDATION_ERROR"
	}

	if !scorePattern.MatchString(event.Score) {
		return "INVALID_SCORE"
	}

	switch event.Type {
	case models.Kickoff,
		models.Goal,
		models.YellowCard,
		models.RedCard,
		models.HalfTimeEvent,
		models.SecondHalf,
		models.FullTime,
		models.ScoreUpdate:
	default:
		return "INVALID_EVENT"
	}

	if event.Minute != nil && (*event.Minute < 0 || *event.Minute > 150) {
		return "INVALID_MINUTE"
	}

	if event.Seq != nil && *event.Seq <= 0 {
		return "INVALID_SEQ"
	}

	switch event.Type {
	case models.Goal, models.YellowCard, models.RedCard:
		team := strings.ToLower(strings.TrimSpace(event.Team))
		if team != "home" && team != "away" {
			return "INVALID_TEAM"
		}

		if strings.TrimSpace(event.Player) == "" {
			return "INVALID_EVENT"
		}
	}

	if event.TS != "" {
		if _, err := time.Parse(time.RFC3339Nano, event.TS); err != nil {
			return "INVALID_EVENT"
		}
	}

	return ""
}

func (h *EventHandler) prepare(
	ctx context.Context,
	event models.Event,
) (models.Event, string) {
	if event.Type == "" {
		event.Type = models.ScoreUpdate
	}

	if code := validateEvent(event); code != "" {
		return event, code
	}

	if h.matches == nil {
		return event, "DEPENDENCY_UNAVAILABLE"
	}

	exists, err := h.matches.MatchExists(ctx, event.MatchID)
	if err != nil {
		return event, "DEPENDENCY_UNAVAILABLE"
	}

	if !exists {
		return event, "MATCH_NOT_FOUND"
	}

	if event.Minute == nil {
		minute := 0
		event.Minute = &minute
	}

	if event.Seq == nil {
		if h.sequence == nil {
			return event, "SEQUENCE_UNAVAILABLE"
		}

		seq, err := h.sequence.Next(ctx, event.MatchID)
		if err != nil || seq <= 0 {
			return event, "SEQUENCE_UNAVAILABLE"
		}

		event.Seq = &seq
	} else if observer, ok := h.sequence.(interface {
		Observe(context.Context, int64, int64) error
	}); ok {
		// Reserve explicitly supplied numbers too: otherwise auto-allocation
		// can collide with an event that has not reached the consumer yet.
		if err := observer.Observe(ctx, event.MatchID, *event.Seq); err != nil {
			return event, "SEQUENCE_UNAVAILABLE"
		}
	}

	if event.TS == "" {
		event.TS = time.Now().UTC().Format(time.RFC3339Nano)
	}

	return event, ""
}

func (h *EventHandler) IngestEvent(w http.ResponseWriter, r *http.Request) {
	var event models.Event

	if err := decodeJSON(w, r, &event); err != nil {
		writeDecodeError(w, err)
		return
	}

	event, code := h.prepare(r.Context(), event)
	if code != "" {
		writeEventError(w, code)
		return
	}

	if h.publisher == nil {
		server.WriteError(
			w,
			http.StatusServiceUnavailable,
			"KAFKA_UNAVAILABLE",
			"Event publisher is unavailable",
		)
		return
	}

	results := h.publisher.PublishBatch(r.Context(), []models.Event{event})

	if len(results) != 1 || results[0] != nil {
		server.WriteError(
			w,
			http.StatusServiceUnavailable,
			"KAFKA_UNAVAILABLE",
			"Could not publish event",
		)
		return
	}

	server.WriteJSON(w, http.StatusAccepted, models.AcceptedResponse{
		Status: "accepted",
	})
}

func (h *EventHandler) IngestBatch(w http.ResponseWriter, r *http.Request) {
	var request models.BatchRequest

	if err := decodeJSON(w, r, &request); err != nil {
		writeDecodeError(w, err)
		return
	}

	if len(request.Events) > 5000 {
		server.WriteError(
			w,
			http.StatusRequestEntityTooLarge,
			"BATCH_TOO_LARGE",
			"Maximum batch size is 5000",
		)
		return
	}

	if len(request.Events) == 0 {
		server.WriteError(
			w,
			http.StatusBadRequest,
			"EMPTY_BATCH",
			"Batch cannot be empty",
		)
		return
	}

	response := models.BatchResponse{
		Status: "accepted",
		Errors: make([]models.BatchError, 0),
	}

	prepared := make([]models.Event, 0, len(request.Events))
	originalIndexes := make([]int, 0, len(request.Events))

	addError := func(index int, code string) {
		response.Rejected++

		if len(response.Errors) < 10 {
			response.Errors = append(response.Errors, models.BatchError{
				Index: index,
				Code:  code,
			})
		}
	}

	for i, event := range request.Events {
		readyEvent, code := h.prepare(r.Context(), event)

		if code != "" {
			addError(i, code)
			continue
		}

		prepared = append(prepared, readyEvent)
		originalIndexes = append(originalIndexes, i)
	}

	publishFailed := false

	if len(prepared) > 0 {
		if h.publisher == nil {
			publishFailed = true

			for _, index := range originalIndexes {
				addError(index, "KAFKA_UNAVAILABLE")
			}
		} else {
			results := h.publisher.PublishBatch(r.Context(), prepared)

			if len(results) != len(prepared) {
				publishFailed = true

				for _, index := range originalIndexes {
					addError(index, "KAFKA_UNAVAILABLE")
				}
			} else {
				for i, index := range originalIndexes {
					if results[i] != nil {
						publishFailed = true
						addError(index, "KAFKA_UNAVAILABLE")
					} else {
						response.Accepted++
					}
				}
			}
		}
	}

	status := http.StatusAccepted

	if response.Accepted == 0 {
		if publishFailed {
			status = http.StatusServiceUnavailable
		} else {
			status = http.StatusBadRequest
		}
	}

	if response.Rejected > 0 {
		response.Status = "partial"
	}

	server.WriteJSON(w, status, response)
}

func decodeJSON(
	w http.ResponseWriter,
	r *http.Request,
	destination interface{},
) error {
	r.Body = http.MaxBytesReader(w, r.Body, 10<<20)

	decoder := json.NewDecoder(r.Body)

	if err := decoder.Decode(destination); err != nil {
		return err
	}

	var extra interface{}

	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("multiple JSON values")
		}
		return err
	}

	return nil
}

func writeDecodeError(w http.ResponseWriter, err error) {
	var maxBytesError *http.MaxBytesError

	if errors.As(err, &maxBytesError) {
		server.WriteError(
			w,
			http.StatusRequestEntityTooLarge,
			"REQUEST_TOO_LARGE",
			"Request body exceeds the maximum allowed size",
		)
		return
	}

	server.WriteError(
		w,
		http.StatusBadRequest,
		"INVALID_JSON",
		"Invalid JSON body",
	)
}

func writeEventError(w http.ResponseWriter, code string) {
	switch code {
	case "MATCH_NOT_FOUND":
		server.WriteError(
			w,
			http.StatusNotFound,
			code,
			"Match does not exist",
		)

	case "DEPENDENCY_UNAVAILABLE", "SEQUENCE_UNAVAILABLE":
		server.WriteError(
			w,
			http.StatusServiceUnavailable,
			code,
			"A required service is unavailable",
		)

	case "INVALID_EVENT", "INVALID_SCORE", "INVALID_MINUTE", "INVALID_TEAM", "INVALID_SEQ":
		server.WriteError(
			w,
			http.StatusUnprocessableEntity,
			code,
			"Invalid event",
		)

	default:
		server.WriteError(
			w,
			http.StatusBadRequest,
			code,
			"Invalid event",
		)
	}
}
