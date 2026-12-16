package handlers

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
)

func callHealth(deps map[string]contracts.HealthChecker) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	NewHealthHandler(deps).ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/health", nil))
	return w
}

func TestHealth(t *testing.T) {
	ok := checkerFunc(func(context.Context) error { return nil })
	down := checkerFunc(func(context.Context) error { return errors.New("secret detail") })

	release := make(chan struct{})
	defer close(release)
	hang := checkerFunc(func(context.Context) error { <-release; return nil })

	w := callHealth(map[string]contracts.HealthChecker{"postgres": ok, "redis": ok})
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"status":"ok"`) {
		t.Fatalf("healthy: %d %s", w.Code, w.Body)
	}
	w = callHealth(map[string]contracts.HealthChecker{"postgres": down, "redis": ok, "kafka": hang})
	body := w.Body.String()
	if w.Code != http.StatusServiceUnavailable || !strings.Contains(body, "kafka, postgres") ||
		strings.Contains(body, "secret") {
		t.Fatalf("unhealthy: %d %s", w.Code, body)
	}
}

func TestCheckersFailWhenNothingListens(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	for _, c := range []contracts.HealthChecker{KafkaChecker(addr), RedisChecker(addr)} {
		if c.Ping(context.Background()) == nil {
			t.Error("want error")
		}
	}
}
