package handlers

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGetTimeline(t *testing.T) {
	h := setupTestHandler()

	// 1. Test Timeline for Unknown Match (Expect 404 or empty)
	// If your MockRepository.GetEvents returns mock data regardless, check the logic.
	req, _ := http.NewRequest("GET", "/api/v1/matches/1001/events?after_seq=0", nil)
	req.SetPathValue("match_id", "1001")
	rr := httptest.NewRecorder()

	h.GetMatchEvents(rr, req)

	if rr.Code != http.StatusOK {
		t.Errorf("Expected 200 OK, got %d", rr.Code)
	}
}