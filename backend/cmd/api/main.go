package main

import (
	"log"
	"net/http"
	"time"

	// Adjust this import path to match your project
	"github.com/MEKA8545/remontada-livescore/backend/internal/handlers"
)

func main() {
	// 1. Initialize the Mocks
	repo := handlers.NewMockRepository()
	cache := handlers.NewMockCache()
	kafka := handlers.NewMockKafka()

	// 2. Initialize the Handler with the mocks
	h := &handlers.Handler{
		repo:      repo,
		cache:     cache,
		publisher: kafka,
	}

	// 3. Setup the Router and Wire the 9 Routes
	mux := http.NewServeMux() // Or use chi.NewRouter() if you installed chi

	// Assuming you are using standard net/http for now:
	mux.HandleFunc("POST /api/v1/matches", h.CreateMatch)
	mux.HandleFunc("GET /api/v1/matches", h.ListMatches)
	mux.HandleFunc("GET /api/v1/matches/{match_id}", h.GetMatch)
	mux.HandleFunc("GET /api/v1/matches/{match_id}/score", h.GetLiveScore)
	mux.HandleFunc("GET /api/v1/matches/{match_id}/events", h.GetMatchEvents)
	mux.HandleFunc("POST /api/v1/events", h.IngestEvent)
	mux.HandleFunc("POST /api/v1/events/batch", h.IngestBatch)
	mux.HandleFunc("GET /api/v1/health", h.HealthCheck)
	mux.HandleFunc("GET /api/v1/stats", h.GetStats)

	// 4. Start the server
	s := &http.Server{
		Addr:              ":8080", // or cfg.AppAddr
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Println("Remontada API listening on :8080 using MOCKS")
	log.Fatal(s.ListenAndServe())
}
