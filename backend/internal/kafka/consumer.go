package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	kafkago "github.com/segmentio/kafka-go"
)

// KafkaReader makes the consumer easier to test without a real Kafka broker.
type KafkaReader interface {
	FetchMessage(ctx context.Context) (kafkago.Message, error)
	CommitMessages(ctx context.Context, messages ...kafkago.Message) error
	Close() error
}

type Consumer struct {
	reader     KafkaReader
	processor  contracts.EventProcessor
	repository contracts.EventRepository
}

func NewConsumer(
	brokers string,
	topic string,
	groupID string,
	processor contracts.EventProcessor,
	repository contracts.EventRepository,
) (*Consumer, error) {

	if strings.TrimSpace(brokers) == "" {
		return nil, fmt.Errorf("Kafka brokers are required")
	}

	if strings.TrimSpace(topic) == "" {
		return nil, fmt.Errorf("Kafka topic is required")
	}

	if strings.TrimSpace(groupID) == "" {
		return nil, fmt.Errorf("Kafka consumer group is required")
	}

	if processor == nil {
		return nil, fmt.Errorf("event processor is required")
	}

	if repository == nil {
		return nil, fmt.Errorf("event repository is required")
	}

	addresses := strings.Split(brokers, ",")
	cleanAddresses := make([]string, 0, len(addresses))

	for _, address := range addresses {
		address = strings.TrimSpace(address)

		if address != "" {
			cleanAddresses = append(cleanAddresses, address)
		}
	}

	if len(cleanAddresses) == 0 {
		return nil, fmt.Errorf("no valid Kafka brokers configured")
	}

	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:        cleanAddresses,
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       10e3,
		MaxBytes:       10e6,
		CommitInterval: 0,
	})

	return NewConsumerWithReader(reader, processor, repository), nil
}

// NewConsumerWithReader allows tests to inject a fake Kafka reader.
func NewConsumerWithReader(
	reader KafkaReader,
	processor contracts.EventProcessor,
	repository contracts.EventRepository,
) *Consumer {
	return &Consumer{
		reader:     reader,
		processor:  processor,
		repository: repository,
	}
}

// Run continuously reads and processes Kafka messages.
// A message is committed only after processing and persistence succeed.
func (c *Consumer) Run(ctx context.Context) error {
	if c == nil || c.reader == nil {
		return fmt.Errorf("Kafka reader is required")
	}

	if c.processor == nil {
		return fmt.Errorf("event processor is required")
	}

	if c.repository == nil {
		return fmt.Errorf("event repository is required")
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		message, err := c.fetchWithRetry(ctx)
		if err != nil {
			return err
		}

		// Keep retrying this message until processing succeeds.
		if err := c.processWithRetry(ctx, message); err != nil {
			return err
		}

		// Do not commit before successful processing and persistence.
		if err := c.commitWithRetry(ctx, message); err != nil {
			return err
		}
	}
}

func (c *Consumer) fetchWithRetry(
	ctx context.Context,
) (kafkago.Message, error) {
	delay := time.Second

	for {
		message, err := c.reader.FetchMessage(ctx)
		if err == nil {
			return message, nil
		}

		if ctx.Err() != nil {
			return kafkago.Message{}, ctx.Err()
		}

		if err := waitForRetry(ctx, delay); err != nil {
			return kafkago.Message{}, err
		}

		delay = nextRetryDelay(delay)
	}
}

func (c *Consumer) processWithRetry(
	ctx context.Context,
	message kafkago.Message,
) error {
	delay := time.Second

	for {
		err := c.processMessage(ctx, message)
		if err == nil {
			return nil
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		// Do not commit a message that failed processing.
		if err := waitForRetry(ctx, delay); err != nil {
			return err
		}

		delay = nextRetryDelay(delay)
	}
}

func (c *Consumer) commitWithRetry(
	ctx context.Context,
	message kafkago.Message,
) error {
	delay := time.Second

	for {
		err := c.reader.CommitMessages(ctx, message)
		if err == nil {
			return nil
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		if err := waitForRetry(ctx, delay); err != nil {
			return err
		}

		delay = nextRetryDelay(delay)
	}
}

func nextRetryDelay(current time.Duration) time.Duration {
	const maxDelay = 30 * time.Second

	current *= 2

	if current > maxDelay {
		return maxDelay
	}

	return current
}

func waitForRetry(
	ctx context.Context,
	delay time.Duration,
) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (c *Consumer) processMessage(
	ctx context.Context,
	message kafkago.Message,
) error {
	var event models.Event

	if err := json.Unmarshal(message.Value, &event); err != nil {
		return fmt.Errorf("decode event: %w", err)
	}

	if event.MatchID <= 0 {
		return fmt.Errorf("invalid match_id")
	}

	if event.Seq == nil {
		return fmt.Errorf("event sequence is missing")
	}

	if event.Minute == nil {
		return fmt.Errorf("event minute is missing")
	}

	if event.Type == "" {
		event.Type = models.ScoreUpdate
	}

	if event.TS == "" {
		return fmt.Errorf("event timestamp is missing")
	}

	normalized := models.NormalizedEvent{
		MatchID: event.MatchID,
		Type:    event.Type,
		Score:   event.Score,
		Minute:  *event.Minute,
		Seq:     *event.Seq,
		EventID: event.EventID,
		Team:    event.Team,
		Player:  event.Player,
		Reason:  event.Reason,
		TS:      event.TS,
	}

	result, err := c.processor.Apply(ctx, normalized)
	if err != nil {
		return fmt.Errorf("apply event: %w", err)
	}

	// SCORE_UPDATE events are not stored in the durable timeline.
	if normalized.Type != models.ScoreUpdate {
		if err := c.repository.SaveEvent(ctx, normalized); err != nil {
			return fmt.Errorf("save event: %w", err)
		}
	}

	if result.StateChanged {
		if err := c.repository.SaveSnapshot(ctx, result.State); err != nil {
			return fmt.Errorf("save snapshot: %w", err)
		}
	}

	return nil
}

func (c *Consumer) Close() error {
	if c == nil || c.reader == nil {
		return nil
	}

	return c.reader.Close()
}
