package handlers

import (
	"encoding/json"
	"net/http"
)

// POST /api/v1/events
func (h *Handler) IngestEvent(w http.ResponseWriter, r *http.Request) {
	var event Event // Your Event struct

	if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
		respondWithError(w, http.StatusBadRequest, "INVALID_JSON", "malformed request")
		return
	}

	// Validation logic (Score format, minute 0-150, match exists)
	if errCode := h.validateEvent(r.Context(), event); errCode != "" {
		respondWithError(w, http.StatusUnprocessableEntity, errCode, "event validation failed")
		return
	}

	// Publish to Kafka (Mock this for now)
	err := h.publisher.PublishEvent(r.Context(), event)
	if err != nil {
		respondWithError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "kafka unreachable")
		return
	}

	respondWithJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
}

// POST /api/v1/events/batch
func (h *Handler) IngestBatch(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Events []Event `json:"events"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		respondWithError(w, http.StatusBadRequest, "INVALID_BODY", "malformed request")
		return
	}

	if len(req.Events) > 5000 {
		respondWithError(w, http.StatusRequestEntityTooLarge, "BATCH_TOO_LARGE", "max 5000 events")
		return
	}

	accepted := 0
	var errors []map[string]interface{}

	// In a real app, you'd batch publish these to Kafka
	for i, event := range req.Events {
		if errCode := h.validateEvent(r.Context(), event); errCode != "" {
			if len(errors) < 10 { // Spec says max 10 errors
				errors = append(errors, map[string]interface{}{"index": i, "code": errCode})
			}
			continue
		}
		// publish to kafka
		accepted++
	}

	respondWithJSON(w, http.StatusAccepted, map[string]interface{}{
		"status":   "accepted",
		"accepted": accepted,
		"rejected": len(req.Events) - accepted,
		"errors":   errors,
	})
}
