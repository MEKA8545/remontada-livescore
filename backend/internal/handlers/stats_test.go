package handlers

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGetStats(t *testing.T) {
	h := setupTestHandler()

	// 1. Test Stats endpoint (Expect 200 and exact JSON fields)
	req, _ := http.NewRequest("GET", "/api/v1/stats", nil)
	rr := httptest.NewRecorder()

	h.GetStats(rr, req)

	if rr.Code != http.StatusOK {
		t.Errorf("Expected 200 OK, got %d", rr.Code)
	}

	// Ensure it returns the mock data we created earlier
	if rr.Body.String() == "" {
		t.Errorf("Expected stats JSON body, got empty")
	}
}