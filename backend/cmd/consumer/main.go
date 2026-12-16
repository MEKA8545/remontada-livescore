package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/cache"
	"github.com/MEKA8545/remontada-livescore/backend/internal/config"
	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/database"
	"github.com/MEKA8545/remontada-livescore/backend/internal/kafka"
	"github.com/MEKA8545/remontada-livescore/backend/internal/metrics"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	"github.com/MEKA8545/remontada-livescore/backend/internal/processor"
)

// The atomic Redis processor needs a complete PostgreSQL recovery whenever
// the Redis match/timeline is missing. Never fabricate an empty timeline.
type recoveringProcessor struct {
	inner *processor.Processor
	cache *cache.Store
	db    *database.Store
}

func (p recoveringProcessor) Apply(ctx context.Context, event models.NormalizedEvent) (models.ApplyResult, error) {
	result, err := p.inner.Apply(ctx, event)
	if err == nil || (!errors.Is(err, contracts.ErrNotFound) && !errors.Is(err, cache.ErrRecoveryRequired)) {
		return result, err
	}

	recovery, err := p.db.LoadMatchRecovery(ctx, event.MatchID)
	if err != nil {
		return models.ApplyResult{}, err
	}
	if err := p.cache.RestoreWithEvents(ctx, recovery); err != nil {
		return models.ApplyResult{}, err
	}
	return p.inner.Apply(ctx, event)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg := config.Load()

	db, err := database.Open(ctx, database.DSN(cfg))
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

	worker, err := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaTopic, cfg.KafkaConsumerGroup,
		recoveringProcessor{inner: processor.New(rdb), cache: redisStore, db: db}, db)
	if err != nil {
		log.Fatal(err)
	}
	defer worker.Close()
	// Consumer.Run handles periodic Flush and Kafka offset commits.
	worker.SetSnapshotWriter(database.NewSnapshotWriter(db, time.Second))
	worker.SetMetrics(metrics.New(metrics.NewRedisBackend(rdb)))

	log.Printf("Remontada Kafka consumer listening on %s (group %s)", cfg.KafkaTopic, cfg.KafkaConsumerGroup)
	if err := worker.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}
