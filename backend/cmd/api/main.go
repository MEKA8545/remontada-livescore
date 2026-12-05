package main

import (
	"log"
	"net/http"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/config"
	"github.com/MEKA8545/remontada-livescore/backend/internal/server"
)

func main() {
	cfg := config.Load()
	// Module A wires real handlers here as their owners implement them.
	s := &http.Server{
		Addr: cfg.AppAddr,
		Handler: server.NewRouter(server.Handlers{}),
		ReadHeaderTimeout: 5*time.Second,
	}
	log.Printf("Remontada API scaffold listening on %s", cfg.AppAddr)
	log.Fatal(s.ListenAndServe())
}
