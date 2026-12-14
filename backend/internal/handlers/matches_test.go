package handlers

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func setupTestHandler() *Handler {
	return &Handler{
		repo:      NewMockRepository(),
		cache:     NewMockCache(),
		publisher: NewMockKafka(),
	}
}

func TestCreateMatch(t *testing.T) {
	h := setupTestHandler()

	// 1. Test Valid Create (Expect 201)
	body := []byte(`{"match_id": 1001, "home_team": "Barcelona", "away_team": "Real Madrid", "start_time": "2025-02-01T20:00:00"}`)
	req, _ := http.NewRequest("POST", "/api/v1/matches", bytes.NewBuffer(body))
	rr := httptest.NewRecorder()

	h.CreateMatch(rr, req)

	if rr.Code != http.StatusCreated {
		t.Errorf("Expected 201 Created, got %d", rr.Code)
	}

	// 2. Test Duplicate Create (Expect 409)
	req, _ = http.NewRequest("POST", "/api/v1/matches", bytes.NewBuffer(body))
	rr = httptest.NewRecorder()
	h.CreateMatch(rr, req)

	if rr.Code != http.StatusConflict {
		t.Errorf("Expected 409 Conflict for duplicate, got %d", rr.Code)
	}

	// 3. Test Invalid JSON (Expect 400)
	req, _ = http.NewRequest("POST", "/api/v1/matches", bytes.NewBuffer([]byte(`{bad json}`)))
	rr = httptest.NewRecorder()
	h.CreateMatch(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Errorf("Expected 400 Bad Request for bad JSON, got %d", rr.Code)
	}
}

func TestListMatches(t *testing.T) {
	h := setupTestHandler()

	// 1. Test Empty List (Expect 200 and [] not null)
	req, _ := http.NewRequest("GET", "/api/v1/matches", nil)
	rr := httptest.NewRecorder()
	h.ListMatches(rr, req)

	if rr.Code != http.StatusOK {
		t.Errorf("Expected 200 OK, got %d", rr.Code)
	}
	
	// Check if JSON contains "matches":[] instead of null
	var res map[string]interface{}
	json.Unmarshal(rr.Body.Bytes(), &res)
	if res["matches"] == nil {
		t.Errorf("Expected empty array [], got null")
	}
}

func TestGetMatchAndScore(t *testing.T) {
	h := setupTestHandler()
	// Seed a match first
	h.repo.CreateMatch(nil, 1001, "Barcelona", "Real Madrid", "2025-02-01T20:00:00")

	// 1. Test Unknown Match (Expect 404)
	req, _ := http.NewRequest("GET", "/api/v1/matches/9999", nil)
	req.SetPathValue("match_id", "9999")
	rr := httptest.NewRecorder()
	h.GetMatch(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Errorf("Expected 404 Not Found, got %d", rr.Code)
	}

	// 2. Test Valid Match (Expect 200)
	req, _ = http.NewRequest("GET", "/api/v1/matches/1001", nil)
	req.SetPathValue("match_id", "1001")
	rr = httptest.NewRecorder()
	h.GetMatch(rr, req)

	if rr.Code != http.StatusOK {
		t.Errorf("Expected 200 OK, got %d", rr.Code)
	}
}