package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/metrics"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	kafkago "github.com/segmentio/kafka-go"
)

// KafkaReader makes the consumer easier to test without a real Kafka broker.
type KafkaReader interface {
	FetchMessage(ctx context.Context) (kafkago.Message, error)
	CommitMessages(ctx context.Context, messages ...kafkago.Message) error
	Close() error
}

// SnapshotWriter buffers match states and persists them periodically.
type SnapshotWriter interface {
	Add(state models.MatchState)
	Flush(ctx context.Context) error
}

type fetchResult struct {
	message kafkago.Message
	err     error
}

type Consumer struct {
	reader         KafkaReader
	processor      contracts.EventProcessor
	repository     contracts.EventRepository
	snapshotWriter SnapshotWriter
	metrics        contracts.Metrics
	flushInterval  time.Duration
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
		reader:        reader,
		processor:     processor,
		repository:    repository,
		flushInterval: time.Second,
	}
}

// SetSnapshotWriter injects the snapshot writer.
// Call this before Run.
func (c *Consumer) SetSnapshotWriter(writer SnapshotWriter) {
	if c == nil {
		return
	}

	c.snapshotWriter = writer
}

// SetMetrics attaches the API's shared Redis-backed counters.
// Metric increments are best effort: failures never block Kafka processing.
func (c *Consumer) SetMetrics(service contracts.Metrics) {
	if c == nil {
		return
	}
	c.metrics = service
}

// SetFlushInterval changes the periodic snapshot flush interval.
// Call this before Run.
func (c *Consumer) SetFlushInterval(interval time.Duration) {
	if c == nil || interval <= 0 {
		return
	}

	c.flushInterval = interval
}

// Run continuously reads and processes Kafka messages.
//
// When a SnapshotWriter is configured, messages are committed only
// after their buffered snapshots have been flushed successfully.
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

	if ctx == nil {
		return fmt.Errorf("context is required")
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	if c.snapshotWriter == nil {
		return c.runWithoutSnapshotWriter(runCtx)
	}

	interval := c.flushInterval
	if interval <= 0 {
		interval = time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	pendingMessages := make([]kafkago.Message, 0)
	fetchChannel := make(chan fetchResult, 1)

	// Only one fetch is active at a time.
	startFetch := func() {
		go func() {
			message, err := c.fetchWithRetry(runCtx)

			select {
			case fetchChannel <- fetchResult{
				message: message,
				err:     err,
			}:
			case <-runCtx.Done():
			}
		}()
	}

	startFetch()

	for {
		select {
		case <-runCtx.Done():
			cancel()

			if len(pendingMessages) > 0 {
				if err := c.flushPendingOnShutdown(pendingMessages); err != nil {
					return fmt.Errorf(
						"flush pending snapshots during shutdown: %w",
						err,
					)
				}
			}

			return runCtx.Err()

		case result := <-fetchChannel:
			if result.err != nil {
				return result.err
			}

			if err := c.processWithRetry(runCtx, result.message); err != nil {
				return err
			}

			pendingMessages = append(
				pendingMessages,
				result.message,
			)

			startFetch()

		case <-ticker.C:
			if len(pendingMessages) == 0 {
				continue
			}

			if err := c.flushAndCommit(runCtx, pendingMessages); err != nil {
				// If cancellation happened during flush/commit,
				// make one final bounded attempt to persist and commit.
				if runCtx.Err() != nil {
					if shutdownErr := c.flushPendingOnShutdown(pendingMessages); shutdownErr != nil {
						return fmt.Errorf(
							"flush pending snapshots during shutdown: %w",
							shutdownErr,
						)
					}

					return runCtx.Err()
				}

				return err
			}

			pendingMessages = pendingMessages[:0]
		}
	}
}

// flushPendingOnShutdown gives pending snapshots a final bounded flush.
func (c *Consumer) flushPendingOnShutdown(
	messages []kafkago.Message,
) error {
	if len(messages) == 0 {
		return nil
	}

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancel()

	return c.flushAndCommit(shutdownCtx, messages)
}

// runWithoutSnapshotWriter preserves the direct repository behavior.
// Each event snapshot is saved before its Kafka message is committed.
func (c *Consumer) runWithoutSnapshotWriter(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		message, err := c.fetchWithRetry(ctx)
		if err != nil {
			return err
		}

		if err := c.processWithRetry(ctx, message); err != nil {
			return err
		}

		if err := c.commitWithRetry(ctx, message); err != nil {
			return fmt.Errorf("commit Kafka message: %w", err)
		}
	}
}

// flushAndCommit never commits messages before a successful snapshot flush.
func (c *Consumer) flushAndCommit(
	ctx context.Context,
	messages []kafkago.Message,
) error {
	if len(messages) == 0 {
		return nil
	}

	if c.snapshotWriter == nil {
		return fmt.Errorf("snapshot writer is required")
	}

	if c.reader == nil {
		return fmt.Errorf("Kafka reader is required")
	}

	if err := c.snapshotWriter.Flush(ctx); err != nil {
		return fmt.Errorf("flush snapshots: %w", err)
	}

	if err := c.commitBatchWithRetry(ctx, messages); err != nil {
		return fmt.Errorf("commit Kafka messages: %w", err)
	}

	return nil
}

// fetchWithRetry retries Kafka fetch errors until the context is cancelled.
// Fetch errors are treated as potentially temporary broker/network failures.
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

// processWithRetry retries only errors explicitly marked as unavailable.
// Permanent validation/processing errors are returned without committing
// the Kafka message.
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

		if errors.Is(err, context.Canceled) ||
			errors.Is(err, context.DeadlineExceeded) {
			return err
		}

		if !errors.Is(err, contracts.ErrUnavailable) {
			return err
		}

		if err := waitForRetry(ctx, delay); err != nil {
			return err
		}

		delay = nextRetryDelay(delay)
	}
}

// Kafka commit failures are returned immediately.
// The message remains uncommitted and Kafka can deliver it again.
func (c *Consumer) commitWithRetry(
	ctx context.Context,
	message kafkago.Message,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	return c.reader.CommitMessages(ctx, message)
}

// Kafka commit failures are returned immediately.
// We do not retry an unknown commit error indefinitely.
func (c *Consumer) commitBatchWithRetry(
	ctx context.Context,
	messages []kafkago.Message,
) error {
	if len(messages) == 0 {
		return nil
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	return c.reader.CommitMessages(ctx, messages...)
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

// normalizeEvent validates the Kafka event and converts it to the
// normalized representation expected by the processor.
func normalizeEvent(event models.Event) (models.NormalizedEvent, error) {
	if event.MatchID <= 0 {
		return models.NormalizedEvent{}, fmt.Errorf("invalid match_id")
	}

	// Sequence allocation belongs to the ingestion/producer path.
	// The consumer must receive an already assigned positive sequence.
	if event.Seq == nil || *event.Seq <= 0 {
		return models.NormalizedEvent{}, fmt.Errorf(
			"invalid or missing event sequence",
		)
	}

	if event.Minute == nil || *event.Minute < 0 || *event.Minute > 150 {
		return models.NormalizedEvent{}, fmt.Errorf(
			"invalid or missing event minute",
		)
	}

	if event.Type == "" {
		event.Type = models.ScoreUpdate
	}

	switch event.Type {
	case models.Kickoff,
		models.Goal,
		models.YellowCard,
		models.RedCard,
		models.HalfTimeEvent,
		models.SecondHalf,
		models.FullTime,
		models.ScoreUpdate:
		// Supported event type.
	default:
		return models.NormalizedEvent{}, fmt.Errorf(
			"unsupported event type: %q",
			event.Type,
		)
	}

	if utf8.RuneCountInString(string(event.Type)) > 16 {
		return models.NormalizedEvent{}, fmt.Errorf("event type exceeds 16 characters")
	}

	if strings.TrimSpace(event.Score) == "" {
		return models.NormalizedEvent{}, fmt.Errorf("event score is required")
	}

	if utf8.RuneCountInString(event.Score) > 9 {
		return models.NormalizedEvent{}, fmt.Errorf("event score exceeds 9 characters")
	}

	if utf8.RuneCountInString(event.EventID) > 64 {
		return models.NormalizedEvent{}, fmt.Errorf("event_id exceeds 64 characters")
	}

	if utf8.RuneCountInString(event.Team) > 80 {
		return models.NormalizedEvent{}, fmt.Errorf("team exceeds 80 characters")
	}

	if utf8.RuneCountInString(event.Player) > 80 {
		return models.NormalizedEvent{}, fmt.Errorf("player exceeds 80 characters")
	}

	if utf8.RuneCountInString(event.Reason) > 24 {
		return models.NormalizedEvent{}, fmt.Errorf("reason exceeds 24 characters")
	}

	switch event.Type {
	case models.Goal, models.YellowCard, models.RedCard:
		if strings.TrimSpace(event.Team) == "" {
			return models.NormalizedEvent{}, fmt.Errorf(
				"team is required for %s",
				event.Type,
			)
		}

		if strings.TrimSpace(event.Player) == "" {
			return models.NormalizedEvent{}, fmt.Errorf(
				"player is required for %s",
				event.Type,
			)
		}
	}

	if event.Type == models.RedCard && event.Reason != "" {
		if event.Reason != "STRAIGHT_RED" &&
			event.Reason != "SECOND_YELLOW" {
			return models.NormalizedEvent{}, fmt.Errorf(
				"invalid red card reason: %q",
				event.Reason,
			)
		}
	}

	// The ingestion service normally supplies the timestamp.
	// Generate one here as a safe fallback for older Kafka messages.
	if strings.TrimSpace(event.TS) == "" {
		event.TS = time.Now().UTC().Format(time.RFC3339Nano)
	} else {
		if _, err := time.Parse(time.RFC3339Nano, event.TS); err != nil {
			return models.NormalizedEvent{}, fmt.Errorf(
				"invalid event timestamp: %w",
				err,
			)
		}
	}

	return models.NormalizedEvent{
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
	}, nil
}

func (c *Consumer) processMessage(
	ctx context.Context,
	message kafkago.Message,
) error {
	if c == nil {
		return fmt.Errorf("consumer is required")
	}

	if c.processor == nil {
		return fmt.Errorf("event processor is required")
	}

	if c.repository == nil {
		return fmt.Errorf("event repository is required")
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	var event models.Event

	if err := json.Unmarshal(message.Value, &event); err != nil {
		return fmt.Errorf("decode event: %w", err)
	}

	normalized, err := normalizeEvent(event)
	if err != nil {
		return err
	}

	result, err := c.processor.Apply(ctx, normalized)
	if err != nil {
		return fmt.Errorf("apply event: %w", err)
	}

	// Validate the processor result before writing anything to PostgreSQL.
	if result.State.MatchID != normalized.MatchID {
		return fmt.Errorf(
			"processor returned invalid match state: got match_id %d, want %d",
			result.State.MatchID,
			normalized.MatchID,
		)
	}

	// Persist every timeline event, including duplicates and stale events.
	// This allows a replay to repair a previous SQL failure after Redis
	// already accepted the event.
	if normalized.Type != models.ScoreUpdate {
		if err := c.repository.SaveEvent(ctx, normalized); err != nil {
			return fmt.Errorf("save event: %w", err)
		}
	}

	// Always add the resulting state, even when StateChanged is false.
	// A previous snapshot write may have failed and needs another attempt.
	if c.snapshotWriter != nil {
		c.snapshotWriter.Add(result.State)
	} else {
		if err := c.repository.SaveSnapshot(ctx, result.State); err != nil {
			return fmt.Errorf("save snapshot: %w", err)
		}
	}

	if c.metrics != nil {
		_ = c.metrics.Add(ctx, metrics.CounterEventsReceived, 1)
		switch {
		case result.Duplicate:
			_ = c.metrics.Add(ctx, metrics.CounterEventsDuplicate, 1)
		case result.Stale:
			_ = c.metrics.Add(ctx, metrics.CounterEventsStale, 1)
		case result.StateChanged:
			_ = c.metrics.Add(ctx, metrics.CounterEventsApplied, 1)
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
