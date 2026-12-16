package main

import (
	"log"
	"net/http"
	"time"

	redis "github.com/redis/go-redis/v9"

	"github.com/MEKA8545/remontada-livescore/backend/internal/config"
	"github.com/MEKA8545/remontada-livescore/backend/internal/handlers"
	"github.com/MEKA8545/remontada-livescore/backend/internal/metrics"
	"github.com/MEKA8545/remontada-livescore/backend/internal/server"
)

func main() {
	cfg := config.Load()

	// Shared Redis client. Issue #4's cache constructor should reuse the same
	// client once merged (see README_ISSUE2.md). Metrics owns its own hash
	// fields and never touches Issue #4's keys except SCARD matches:ids.
	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	metricsService := metrics.New(metrics.NewRedisBackend(rdb))

	// Issue #2 handlers. Only Metrics is supplied here on this branch because
	// Repository / Cache / Timeline live in teammate-owned packages that are
	// not yet merged. GetStats is fully functional; other A endpoints will be
	// wired during integration once those packages exist.
	apiHandlers := handlers.New(handlers.Dependencies{
		Metrics: metricsService,
	})

	routes := server.Handlers{
		Stats: http.HandlerFunc(apiHandlers.GetStats),
		// Pending production wiring (see README_ISSUE2.md):
		//   CreateMatch  http.HandlerFunc(apiHandlers.CreateMatch)   // needs Issue #5 database.Store
		//   ListMatches  http.HandlerFunc(apiHandlers.ListMatches)   // needs Issue #4 cache.Store + Issue #5 database.Store
		//   GetMatch     http.HandlerFunc(apiHandlers.GetMatch)      // same as above
		//   GetTimeline  http.HandlerFunc(apiHandlers.GetTimeline)   // needs composite cache->db TimelineReader
		//   GetScore     (Issue #4 owner)
		//   IngestEvent  (Issue #3 owner)
		//   IngestBatch  (Issue #3 owner)
		//   Health       (Issue #5 owner)
	}

	router := server.NewRouter(routes)
	// Count every handled request in the shared metrics hash.
	wrapped := metrics.Middleware(metricsService, router)

	s := &http.Server{
		Addr:              cfg.AppAddr,
		Handler:           wrapped,
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Printf("Remontada API listening on %s", cfg.AppAddr)
	log.Fatal(s.ListenAndServe())
}
