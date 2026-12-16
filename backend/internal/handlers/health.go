package handlers

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	"github.com/MEKA8545/remontada-livescore/backend/internal/server"
)

const healthTimeout = 2 * time.Second

func NewHealthHandler(deps map[string]contracts.HealthChecker) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), healthTimeout)
		defer cancel()

		type result struct {
			name string
			err  error
		}
		results := make(chan result, len(deps))
		for name, dep := range deps {
			go func() { results <- result{name, dep.Ping(ctx)} }()
		}
		waiting := make(map[string]bool, len(deps))
		for name := range deps {
			waiting[name] = true
		}
		var failed []string
	collect:
		for len(waiting) > 0 {
			select {
			case res := <-results:
				delete(waiting, res.name)
				if res.err != nil {
					failed = append(failed, res.name)
				}
			case <-ctx.Done():
				for name := range waiting {
					failed = append(failed, name)
				}
				break collect
			}
		}
		if len(failed) > 0 {
			sort.Strings(failed)

			server.WriteError(w, http.StatusServiceUnavailable, "UNAVAILABLE",
				"dependency unavailable: "+strings.Join(failed, ", "))
			return
		}
		server.WriteJSON(w, http.StatusOK, models.HealthResponse{
			Status: "ok", Time: time.Now().UTC().Format(time.RFC3339),
		})
	})
}

type checkerFunc func(context.Context) error

func (f checkerFunc) Ping(ctx context.Context) error { return f(ctx) }

func dial(ctx context.Context, addr string) (net.Conn, error) {
	var d net.Dialer
	return d.DialContext(ctx, "tcp", addr)
}

func KafkaChecker(brokers string) contracts.HealthChecker {
	return checkerFunc(func(ctx context.Context) error {
		err := errors.New("no brokers configured")
		for _, addr := range strings.Split(brokers, ",") {
			var conn net.Conn
			if conn, err = dial(ctx, strings.TrimSpace(addr)); err == nil {
				return conn.Close()
			}
		}
		return err
	})
}

func RedisChecker(addr string) contracts.HealthChecker {
	return checkerFunc(func(ctx context.Context) error {
		conn, err := dial(ctx, addr)
		if err != nil {
			return err
		}
		defer conn.Close()
		if deadline, ok := ctx.Deadline(); ok {
			if err := conn.SetDeadline(deadline); err != nil {
				return err
			}
		}
		if _, err := io.WriteString(conn, "PING\r\n"); err != nil {
			return err
		}
		line, err := bufio.NewReader(conn).ReadString('\n')
		if err != nil {
			return err
		}
		if line != "+PONG\r\n" {
			return fmt.Errorf("unexpected Redis reply")
		}
		return nil
	})
}
