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

// KafkaWriter makes the producer easier to test without a real Kafka broker.
type KafkaWriter interface {
	WriteMessages(context.Context, ...kafkago.Message) error
	Close() error
}

type Producer struct {
	writer KafkaWriter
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

func newProducerWithWriter(writer KafkaWriter) *Producer {
	return &Producer{writer: writer}
}

func (p *Producer) PublishBatch(ctx context.Context, events []models.Event) []error {
	results := make([]error, len(events))

	if len(events) == 0 {
		return results
	}

	if p == nil || p.writer == nil {
		for i := range events {
			results[i] = fmt.Errorf("Kafka writer is not initialized")
		}
		return results
	}

	messages := make([]kafkago.Message, 0, len(events))
	originalIndexes := make([]int, 0, len(events))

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

		messages = append(messages, kafkago.Message{
			Key:   []byte(strconv.FormatInt(event.MatchID, 10)),
			Value: value,
		})
		originalIndexes = append(originalIndexes, i)
	}

	if len(messages) == 0 {
		return results
	}

	err := p.writer.WriteMessages(ctx, messages...)
	if err == nil {
		return results
	}

	if writeErrors, ok := err.(kafkago.WriteErrors); ok {
		for i, writeErr := range writeErrors {
			if writeErr == nil {
				continue
			}

			if i >= len(originalIndexes) {
				break
			}

			originalIndex := originalIndexes[i]
			results[originalIndex] = fmt.Errorf(
				"event %d: publish to Kafka: %w",
				originalIndex,
				writeErr,
			)
		}
		return results
	}

	for _, originalIndex := range originalIndexes {
		results[originalIndex] = fmt.Errorf(
			"event %d: publish to Kafka: %w",
			originalIndex,
			err,
		)
	}

	return results
}

func (p *Producer) Close() error {
	if p == nil || p.writer == nil {
		return nil
	}

	return p.writer.Close()
}
