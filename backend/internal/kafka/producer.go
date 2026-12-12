package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/config"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	kafkago "github.com/segmentio/kafka-go"
)

type Producer struct {
	writer *kafkago.Writer
}

func NewProducer(cfg config.Config) (*Producer, error) {
	brokers := strings.Split(cfg.KafkaBrokers, ",")

	var addresses []string
	for _, broker := range brokers {
		broker = strings.TrimSpace(broker)
		if broker != "" {
			addresses = append(addresses, broker)
		}
	}

	if len(addresses) == 0 {
		return nil, fmt.Errorf("no Kafka brokers configured")
	}

	if cfg.KafkaTopic == "" {
		return nil, fmt.Errorf("Kafka topic is empty")
	}

	writer := &kafkago.Writer{
		Addr:         kafkago.TCP(addresses...),
		Topic:        cfg.KafkaTopic,
		Balancer:     &kafkago.Hash{},
		RequiredAcks: kafkago.RequireOne,
		BatchTimeout: 5 * time.Millisecond,
		BatchSize:    100,
		Compression:  kafkago.Lz4,
		Async:        false,
	}

	return &Producer{writer: writer}, nil
}

func (p *Producer) PublishBatch(
	ctx context.Context,
	events []models.Event,
) []error {
	results := make([]error, len(events))

	for i, event := range events {
		if event.MatchID <= 0 {
			results[i] = fmt.Errorf("event %d: invalid match_id", i)
			continue
		}

		value, err := json.Marshal(event)
		if err != nil {
			results[i] = fmt.Errorf("event %d: encode event: %w", i, err)
			continue
		}

		message := kafkago.Message{
			Key:   []byte(strconv.FormatInt(event.MatchID, 10)),
			Value: value,
		}

		if err := p.writer.WriteMessages(ctx, message); err != nil {
			results[i] = fmt.Errorf("event %d: publish to Kafka: %w", i, err)
		}
	}

	return results
}

func (p *Producer) Close() error {
	if p == nil || p.writer == nil {
		return nil
	}

	return p.writer.Close()
}
