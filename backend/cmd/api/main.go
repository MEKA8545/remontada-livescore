package main

import (
	"context"
	"log"
	"net/http"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/config"
	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/database"
	"github.com/MEKA8545/remontada-livescore/backend/internal/handlers"
	"github.com/MEKA8545/remontada-livescore/backend/internal/server"
)

func main() {
	cfg := config.Load()
	db, err := database.Open(context.Background(), database.DSN(cfg))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	// Module A wires real handlers here as their owners implement them.
	s := &http.Server{
		Addr: cfg.AppAddr,
		Handler: server.NewRouter(server.Handlers{
			Health: handlers.NewHealthHandler(map[string]contracts.HealthChecker{
				"postgres": db,
				"redis":    handlers.RedisChecker(cfg.RedisAddr),
				"kafka":    handlers.KafkaChecker(cfg.KafkaBrokers),
			}),
		}),
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("Remontada API listening on %s", cfg.AppAddr)
	log.Print(s.ListenAndServe())
}
