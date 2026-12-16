package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/cache"
	"github.com/MEKA8545/remontada-livescore/backend/internal/config"
	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/database"
	"github.com/MEKA8545/remontada-livescore/backend/internal/handlers"
	"github.com/MEKA8545/remontada-livescore/backend/internal/kafka"
	"github.com/MEKA8545/remontada-livescore/backend/internal/metrics"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	"github.com/MEKA8545/remontada-livescore/backend/internal/server"
	"github.com/redis/go-redis/v9"
)

// A nonempty Redis index is not proof that every durable match is indexed.
// Verify the count before returning a cache-only page. The handler falls
// back to PostgreSQL on a miss or an incomplete index.
type apiCache struct {
	*cache.Store
	db     *database.Store
	client *redis.Client
}

func (c apiCache) ListMatches(ctx context.Context, q models.MatchQuery) ([]models.MatchView, int, error) {
	_, total, err := c.db.ListMatches(ctx, models.MatchQuery{Status: "all", Limit: 1})
	if err != nil {
		return nil, 0, err
	}
	count, err := c.client.SCard(ctx, cache.IDsKey).Result()
	if err != nil || count != int64(total) {
		return nil, 0, contracts.ErrUnavailable
	}
	return c.Store.ListMatches(ctx, q)
}

// The timeline is served from Redis when complete; PostgreSQL is durable.
type timelineReader struct {
	cache *cache.Store
	db    *database.Store
}

func (t timelineReader) ListEvents(ctx context.Context, id, afterSeq int64, limit int) ([]models.TimelineEvent, error) {
	events, err := t.cache.ListEvents(ctx, id, afterSeq, limit)
	if err == nil {
		return events, nil
	}
	return t.db.ListEvents(ctx, id, afterSeq, limit)
}

var _ contracts.MatchCache = apiCache{}
var _ contracts.TimelineReader = timelineReader{}

func main() {
	cfg := config.Load()
	db, err := database.Open(context.Background(), database.DSN(cfg))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	rdb, err := cache.NewClient(cfg.RedisAddr)
	if err != nil {
		log.Fatal(err)
	}
	defer rdb.Close()
	redisStore := cache.New(rdb)
	metricsService := metrics.New(metrics.NewRedisBackend(rdb))
	producer, err := kafka.NewProducer(cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer producer.Close()
	// PostgreSQL allocates event sequence numbers.
	eventsAPI := handlers.NewEventHandler(producer, db, db)

	api := handlers.New(handlers.Dependencies{
		Repository: db,
		Cache:      apiCache{Store: redisStore, db: db, client: rdb},
		Timeline:   timelineReader{cache: redisStore, db: db},
		Metrics:    metricsService,
	})

	router := server.NewRouter(server.Handlers{
		CreateMatch: http.HandlerFunc(api.CreateMatch),
		ListMatches: http.HandlerFunc(api.ListMatches),
		GetMatch:    http.HandlerFunc(api.GetMatch),
		GetScore:    handlers.NewScoreHandler(redisStore, db),
		GetTimeline: http.HandlerFunc(api.GetTimeline),
		IngestEvent: http.HandlerFunc(eventsAPI.IngestEvent),
		IngestBatch: http.HandlerFunc(eventsAPI.IngestBatch),
		Stats:       http.HandlerFunc(api.GetStats),
		Health: handlers.NewHealthHandler(map[string]contracts.HealthChecker{
			"postgres": db,
			"redis":    redisStore,
			"kafka":    handlers.KafkaChecker(cfg.KafkaBrokers),
		}),
	})

	s := &http.Server{
		Addr:              cfg.AppAddr,
		Handler:           metrics.Middleware(metricsService, router),
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("Remontada API listening on %s", cfg.AppAddr)
	if err := s.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Print(err)
	}
}
