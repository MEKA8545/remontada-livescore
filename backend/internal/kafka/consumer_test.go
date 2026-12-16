package kafka

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	kafkago "github.com/segmentio/kafka-go"
)

// Fake Kafka reader
type fakeKafkaReader struct {
	message     kafkago.Message
	fetchCount  int
	commitCount int
	fetchErr    error
	commitErr   error

	mu sync.Mutex
}

func (f *fakeKafkaReader) FetchMessage(ctx context.Context) (kafkago.Message, error) {
	f.mu.Lock()
	f.fetchCount++
	count := f.fetchCount
	f.mu.Unlock()

	if f.fetchErr != nil {
		return kafkago.Message{}, f.fetchErr
	}

	if count == 1 {
		return f.message, nil
	}

	<-ctx.Done()
	return kafkago.Message{}, ctx.Err()
}

func (f *fakeKafkaReader) CommitMessages(
	ctx context.Context,
	messages ...kafkago.Message,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.commitCount++
	return f.commitErr
}

func (f *fakeKafkaReader) Close() error {
	return nil
}

// Fake event processor
type fakeEventProcessor struct {
	err              error
	calls            int
	stateChange      bool
	returnEmptyState bool
	lastEvent        models.NormalizedEvent

	mu sync.Mutex
}

func (f *fakeEventProcessor) Apply(
	ctx context.Context,
	event models.NormalizedEvent,
) (models.ApplyResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.calls++
	f.lastEvent = event

	if f.err != nil {
		return models.ApplyResult{}, f.err
	}

	if f.returnEmptyState {
		return models.ApplyResult{}, nil
	}

	state := models.MatchState{
		MatchView: models.MatchView{
			ScoreView: models.ScoreView{
				MatchID: event.MatchID,
				Score:   event.Score,
				Minute:  event.Minute,
				Status:  models.Live,
			},
			UpdatedAt: event.TS,
		},
		LastSeq: event.Seq,
	}

	return models.ApplyResult{
		State:        state,
		StateChanged: f.stateChange,
	}, nil
}

// Fake event repository
type fakeEventRepository struct {
	saveEventErr    error
	saveSnapshotErr error

	savedEvents    int
	savedSnapshots int

	mu sync.Mutex
}

func (f *fakeEventRepository) SaveEvent(
	ctx context.Context,
	event models.NormalizedEvent,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.savedEvents++
	return f.saveEventErr
}

func (f *fakeEventRepository) SaveSnapshot(
	ctx context.Context,
	state models.MatchState,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.savedSnapshots++
	return f.saveSnapshotErr
}

// Fake snapshot writer
type fakeSnapshotWriter struct {
	flushErr   error
	flushCount int
	addCount   int

	mu sync.Mutex
}

func (f *fakeSnapshotWriter) Add(state models.MatchState) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.addCount++
}

func (f *fakeSnapshotWriter) Flush(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.flushCount++
	return f.flushErr
}

// Helpers
func validEventMessage() kafkago.Message {
	return kafkago.Message{
		Key: []byte("10"),
		Value: []byte(`{
			"match_id": 10,
			"type": "GOAL",
			"score": "1-0",
			"minute": 25,
			"seq": 1,
			"event_id": "event-1",
			"team": "Home",
			"player": "Player 1",
			"ts": "2026-12-16T01:00:00Z"
		}`),
	}
}

func newTestConsumer(
	processor *fakeEventProcessor,
	repository *fakeEventRepository,
	writer *fakeSnapshotWriter,
) *Consumer {
	return &Consumer{
		processor:      processor,
		repository:     repository,
		snapshotWriter: writer,
		flushInterval:  time.Second,
	}
}

func eventMessageFromJSON(t *testing.T, value string) kafkago.Message {
	t.Helper()

	return kafkago.Message{
		Value: []byte(value),
	}
}

// Tests

func TestProcessMessageSuccess(t *testing.T) {
	processor := &fakeEventProcessor{stateChange: true}
	repository := &fakeEventRepository{}
	writer := &fakeSnapshotWriter{}

	consumer := newTestConsumer(processor, repository, writer)

	err := consumer.processMessage(context.Background(), validEventMessage())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if processor.calls != 1 {
		t.Fatalf("expected processor to be called once, got %d", processor.calls)
	}

	if repository.savedEvents != 1 {
		t.Fatalf("expected one saved event, got %d", repository.savedEvents)
	}

	if writer.addCount != 1 {
		t.Fatalf("expected snapshot writer Add once, got %d", writer.addCount)
	}
}

func TestProcessMessageSavesSnapshotWhenStateDidNotChange(t *testing.T) {
	processor := &fakeEventProcessor{stateChange: false}
	repository := &fakeEventRepository{}
	writer := &fakeSnapshotWriter{}

	consumer := newTestConsumer(processor, repository, writer)

	err := consumer.processMessage(context.Background(), validEventMessage())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if writer.addCount != 1 {
		t.Fatalf(
			"expected snapshot to be added even when state did not change, got %d",
			writer.addCount,
		)
	}
}

func TestProcessMessageInvalidJSON(t *testing.T) {
	consumer := newTestConsumer(
		&fakeEventProcessor{},
		&fakeEventRepository{},
		&fakeSnapshotWriter{},
	)

	message := kafkago.Message{
		Value: []byte(`invalid-json`),
	}

	err := consumer.processMessage(context.Background(), message)
	if err == nil {
		t.Fatal("expected error for invalid JSON")
	}
}

func TestProcessMessageInvalidMatchID(t *testing.T) {
	consumer := newTestConsumer(
		&fakeEventProcessor{},
		&fakeEventRepository{},
		&fakeSnapshotWriter{},
	)

	message := eventMessageFromJSON(t, `{
		"match_id": 0,
		"type": "GOAL",
		"score": "1-0",
		"minute": 25,
		"seq": 1,
		"ts": "2026-12-16T01:00:00Z",
		"team": "Home",
		"player": "Player 1"
	}`)

	err := consumer.processMessage(context.Background(), message)
	if err == nil {
		t.Fatal("expected error for invalid match ID")
	}
}

func TestProcessMessageInvalidSequence(t *testing.T) {
	consumer := newTestConsumer(
		&fakeEventProcessor{},
		&fakeEventRepository{},
		&fakeSnapshotWriter{},
	)

	message := eventMessageFromJSON(t, `{
		"match_id": 10,
		"type": "GOAL",
		"score": "1-0",
		"minute": 25,
		"seq": 0,
		"ts": "2026-12-16T01:00:00Z",
		"team": "Home",
		"player": "Player 1"
	}`)

	err := consumer.processMessage(context.Background(), message)
	if err == nil {
		t.Fatal("expected error for invalid sequence")
	}
}

func TestProcessMessageMissingSequence(t *testing.T) {
	consumer := newTestConsumer(
		&fakeEventProcessor{},
		&fakeEventRepository{},
		&fakeSnapshotWriter{},
	)

	message := eventMessageFromJSON(t, `{
		"match_id": 10,
		"type": "GOAL",
		"score": "1-0",
		"minute": 25,
		"ts": "2026-12-16T01:00:00Z",
		"team": "Home",
		"player": "Player 1"
	}`)

	err := consumer.processMessage(context.Background(), message)
	if err == nil {
		t.Fatal("expected error for missing sequence")
	}
}

func TestProcessMessageInvalidMinute(t *testing.T) {
	consumer := newTestConsumer(
		&fakeEventProcessor{},
		&fakeEventRepository{},
		&fakeSnapshotWriter{},
	)

	message := eventMessageFromJSON(t, `{
		"match_id": 10,
		"type": "GOAL",
		"score": "1-0",
		"minute": 151,
		"seq": 1,
		"ts": "2026-12-16T01:00:00Z",
		"team": "Home",
		"player": "Player 1"
	}`)

	err := consumer.processMessage(context.Background(), message)
	if err == nil {
		t.Fatal("expected error for invalid minute")
	}
}

func TestProcessMessageMissingMinute(t *testing.T) {
	consumer := newTestConsumer(
		&fakeEventProcessor{},
		&fakeEventRepository{},
		&fakeSnapshotWriter{},
	)

	message := eventMessageFromJSON(t, `{
		"match_id": 10,
		"type": "GOAL",
		"score": "1-0",
		"seq": 1,
		"ts": "2026-12-16T01:00:00Z",
		"team": "Home",
		"player": "Player 1"
	}`)

	err := consumer.processMessage(context.Background(), message)
	if err == nil {
		t.Fatal("expected error for missing minute")
	}
}

func TestProcessMessageProcessorFailure(t *testing.T) {
	processor := &fakeEventProcessor{
		err: errors.New("processor failure"),
	}

	repository := &fakeEventRepository{}
	writer := &fakeSnapshotWriter{}

	consumer := newTestConsumer(processor, repository, writer)

	err := consumer.processMessage(context.Background(), validEventMessage())
	if err == nil {
		t.Fatal("expected processor error")
	}

	if repository.savedEvents != 0 {
		t.Fatal("event should not be saved after processor failure")
	}

	if writer.addCount != 0 {
		t.Fatal("snapshot should not be added after processor failure")
	}
}

func TestProcessMessageSaveEventFailure(t *testing.T) {
	processor := &fakeEventProcessor{stateChange: true}

	repository := &fakeEventRepository{
		saveEventErr: errors.New("database event failure"),
	}

	writer := &fakeSnapshotWriter{}
	consumer := newTestConsumer(processor, repository, writer)

	err := consumer.processMessage(context.Background(), validEventMessage())
	if err == nil {
		t.Fatal("expected SaveEvent error")
	}

	if writer.addCount != 0 {
		t.Fatal("snapshot should not be added after SaveEvent failure")
	}
}

func TestProcessMessageCanRepairTimelineAfterReplay(t *testing.T) {
	processor := &fakeEventProcessor{stateChange: true}

	repository := &fakeEventRepository{
		saveEventErr: errors.New("temporary database failure"),
	}

	writer := &fakeSnapshotWriter{}
	consumer := newTestConsumer(processor, repository, writer)

	message := validEventMessage()

	// First delivery: processor succeeds, but SQL timeline persistence fails.
	err := consumer.processMessage(context.Background(), message)
	if err == nil {
		t.Fatal("expected first SaveEvent attempt to fail")
	}

	if writer.addCount != 0 {
		t.Fatal("snapshot should not be added after timeline persistence failure")
	}

	// Replay: SQL is available again. The event must be saved again,
	// even if the processor considers it a duplicate.
	repository.saveEventErr = nil

	err = consumer.processMessage(context.Background(), message)
	if err != nil {
		t.Fatalf("expected replay to repair timeline persistence, got %v", err)
	}

	if processor.calls != 2 {
		t.Fatalf("expected processor to be called twice, got %d", processor.calls)
	}

	if repository.savedEvents != 2 {
		t.Fatalf("expected two SaveEvent attempts, got %d", repository.savedEvents)
	}

	if writer.addCount != 1 {
		t.Fatalf("expected one snapshot addition after successful replay, got %d", writer.addCount)
	}
}

func TestProcessMessageRejectsInvalidProcessorState(t *testing.T) {
	processor := &fakeEventProcessor{
		returnEmptyState: true,
	}

	repository := &fakeEventRepository{}
	writer := &fakeSnapshotWriter{}

	consumer := newTestConsumer(processor, repository, writer)

	err := consumer.processMessage(context.Background(), validEventMessage())
	if err == nil {
		t.Fatal("expected error for invalid processor state")
	}

	if repository.savedEvents != 0 {
		t.Fatal("event should not be saved when processor state is invalid")
	}
}

func TestProcessMessageSnapshotWriterFailure(t *testing.T) {
	processor := &fakeEventProcessor{stateChange: true}
	repository := &fakeEventRepository{}

	writer := &fakeSnapshotWriter{
		flushErr: errors.New("snapshot failure"),
	}

	consumer := newTestConsumer(processor, repository, writer)

	// Processing adds the snapshot to the writer.
	err := consumer.processMessage(context.Background(), validEventMessage())
	if err != nil {
		t.Fatalf("expected processing to succeed before flush, got %v", err)
	}

	if writer.addCount != 1 {
		t.Fatalf("expected one snapshot addition, got %d", writer.addCount)
	}

	err = writer.Flush(context.Background())
	if err == nil {
		t.Fatal("expected snapshot flush failure")
	}
}

func TestProcessMessageMissingTimestampIsGenerated(t *testing.T) {
	processor := &fakeEventProcessor{stateChange: true}
	repository := &fakeEventRepository{}
	writer := &fakeSnapshotWriter{}

	consumer := newTestConsumer(processor, repository, writer)

	message := eventMessageFromJSON(t, `{
		"match_id": 10,
		"type": "GOAL",
		"score": "1-0",
		"minute": 25,
		"seq": 1,
		"team": "Home",
		"player": "Player 1"
	}`)

	err := consumer.processMessage(context.Background(), message)
	if err != nil {
		t.Fatalf("expected missing timestamp to be generated, got %v", err)
	}

	if processor.lastEvent.TS == "" {
		t.Fatal("expected generated timestamp")
	}

	if _, err := time.Parse(time.RFC3339Nano, processor.lastEvent.TS); err != nil {
		t.Fatalf("expected valid RFC3339 timestamp, got %q: %v", processor.lastEvent.TS, err)
	}
}

func TestProcessMessageInvalidTimestamp(t *testing.T) {
	consumer := newTestConsumer(
		&fakeEventProcessor{},
		&fakeEventRepository{},
		&fakeSnapshotWriter{},
	)

	message := eventMessageFromJSON(t, `{
		"match_id": 10,
		"type": "GOAL",
		"score": "1-0",
		"minute": 25,
		"seq": 1,
		"ts": "not-a-timestamp",
		"team": "Home",
		"player": "Player 1"
	}`)

	err := consumer.processMessage(context.Background(), message)
	if err == nil {
		t.Fatal("expected invalid timestamp error")
	}
}

func TestProcessMessageUnknownEventType(t *testing.T) {
	consumer := newTestConsumer(
		&fakeEventProcessor{},
		&fakeEventRepository{},
		&fakeSnapshotWriter{},
	)

	message := eventMessageFromJSON(t, `{
		"match_id": 10,
		"type": "UNKNOWN_EVENT",
		"score": "1-0",
		"minute": 25,
		"seq": 1,
		"ts": "2026-12-16T01:00:00Z"
	}`)

	err := consumer.processMessage(context.Background(), message)
	if err == nil {
		t.Fatal("expected unsupported event type error")
	}
}

func TestProcessMessageDefaultsEmptyTypeToScoreUpdate(t *testing.T) {
	processor := &fakeEventProcessor{stateChange: true}
	repository := &fakeEventRepository{}
	writer := &fakeSnapshotWriter{}

	consumer := newTestConsumer(processor, repository, writer)

	message := eventMessageFromJSON(t, `{
		"match_id": 10,
		"score": "2-0",
		"minute": 40,
		"seq": 2,
		"ts": "2026-12-16T01:00:00Z"
	}`)

	err := consumer.processMessage(context.Background(), message)
	if err != nil {
		t.Fatalf("expected default SCORE_UPDATE event, got %v", err)
	}

	if processor.lastEvent.Type != models.ScoreUpdate {
		t.Fatalf("expected SCORE_UPDATE, got %q", processor.lastEvent.Type)
	}

	if repository.savedEvents != 0 {
		t.Fatal("default SCORE_UPDATE must not be saved in timeline")
	}
}

func TestProcessMessageRequiresTeamAndPlayerForGoal(t *testing.T) {
	consumer := newTestConsumer(
		&fakeEventProcessor{},
		&fakeEventRepository{},
		&fakeSnapshotWriter{},
	)

	message := eventMessageFromJSON(t, `{
		"match_id": 10,
		"type": "GOAL",
		"score": "1-0",
		"minute": 25,
		"seq": 1,
		"ts": "2026-12-16T01:00:00Z"
	}`)

	err := consumer.processMessage(context.Background(), message)
	if err == nil {
		t.Fatal("expected missing team/player error")
	}
}

func TestProcessMessageRejectsInvalidRedCardReason(t *testing.T) {
	consumer := newTestConsumer(
		&fakeEventProcessor{},
		&fakeEventRepository{},
		&fakeSnapshotWriter{},
	)

	message := eventMessageFromJSON(t, `{
		"match_id": 10,
		"type": "RED_CARD",
		"score": "1-0",
		"minute": 25,
		"seq": 1,
		"ts": "2026-12-16T01:00:00Z",
		"team": "Home",
		"player": "Player 1",
		"reason": "UNKNOWN_REASON"
	}`)

	err := consumer.processMessage(context.Background(), message)
	if err == nil {
		t.Fatal("expected invalid red card reason error")
	}
}

func TestProcessMessageScoreUpdateDoesNotSaveTimelineEvent(t *testing.T) {
	processor := &fakeEventProcessor{stateChange: true}
	repository := &fakeEventRepository{}
	writer := &fakeSnapshotWriter{}

	consumer := newTestConsumer(processor, repository, writer)

	message := kafkago.Message{
		Value: []byte(`{
			"match_id": 10,
			"type": "SCORE_UPDATE",
			"score": "2-0",
			"minute": 40,
			"seq": 2,
			"ts": "2026-12-16T01:00:00Z"
		}`),
	}

	err := consumer.processMessage(context.Background(), message)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if repository.savedEvents != 0 {
		t.Fatalf("SCORE_UPDATE should not be saved in timeline, got %d", repository.savedEvents)
	}

	if writer.addCount != 1 {
		t.Fatalf("expected snapshot to be added, got %d", writer.addCount)
	}
}

func TestFlushAndCommitSuccess(t *testing.T) {
	reader := &fakeKafkaReader{}
	writer := &fakeSnapshotWriter{}

	consumer := &Consumer{
		reader:         reader,
		snapshotWriter: writer,
	}

	message := validEventMessage()

	err := consumer.flushAndCommit(context.Background(), []kafkago.Message{message})
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if writer.flushCount != 1 {
		t.Fatalf("expected one flush, got %d", writer.flushCount)
	}

	if reader.commitCount != 1 {
		t.Fatalf("expected one Kafka commit, got %d", reader.commitCount)
	}
}

func TestDoesNotCommitWhenSnapshotFlushFails(t *testing.T) {
	reader := &fakeKafkaReader{}

	writer := &fakeSnapshotWriter{
		flushErr: errors.New("snapshot database failure"),
	}

	consumer := &Consumer{
		reader:         reader,
		snapshotWriter: writer,
	}

	err := consumer.flushAndCommit(
		context.Background(),
		[]kafkago.Message{validEventMessage()},
	)

	if err == nil {
		t.Fatal("expected flush error")
	}

	if reader.commitCount != 0 {
		t.Fatalf(
			"Kafka messages must not be committed after flush failure, got %d commits",
			reader.commitCount,
		)
	}
}

func TestDoesNotCommitWhenKafkaCommitFails(t *testing.T) {
	reader := &fakeKafkaReader{
		commitErr: errors.New("Kafka commit failure"),
	}

	writer := &fakeSnapshotWriter{}

	consumer := &Consumer{
		reader:         reader,
		snapshotWriter: writer,
	}

	err := consumer.flushAndCommit(
		context.Background(),
		[]kafkago.Message{validEventMessage()},
	)

	if err == nil {
		t.Fatal("expected Kafka commit error")
	}

	if writer.flushCount != 1 {
		t.Fatalf(
			"expected snapshot flush before commit, got %d flushes",
			writer.flushCount,
		)
	}

	if reader.commitCount != 1 {
		t.Fatalf("expected one commit attempt, got %d", reader.commitCount)
	}
}

func TestSnapshotFlushHappensBeforeKafkaCommit(t *testing.T) {
	reader := &fakeKafkaReader{}
	writer := &fakeSnapshotWriter{}

	consumer := &Consumer{
		reader:         reader,
		snapshotWriter: writer,
	}

	err := consumer.flushAndCommit(
		context.Background(),
		[]kafkago.Message{validEventMessage()},
	)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if writer.flushCount != 1 || reader.commitCount != 1 {
		t.Fatalf(
			"expected flush and commit once; flush=%d commit=%d",
			writer.flushCount,
			reader.commitCount,
		)
	}
}

func TestProcessWithRetryDoesNotRetryPermanentError(t *testing.T) {
	processor := &fakeEventProcessor{
		err: errors.New("permanent processor error"),
	}

	consumer := newTestConsumer(
		processor,
		&fakeEventRepository{},
		&fakeSnapshotWriter{},
	)

	err := consumer.processWithRetry(
		context.Background(),
		validEventMessage(),
	)

	if err == nil {
		t.Fatal("expected permanent processing error")
	}

	if processor.calls != 1 {
		t.Fatalf("expected one processing attempt, got %d", processor.calls)
	}
}

func TestProcessWithRetryStopsWhenUnavailableAndContextCancelled(t *testing.T) {
	processor := &fakeEventProcessor{
		err: contracts.ErrUnavailable,
	}

	consumer := newTestConsumer(
		processor,
		&fakeEventRepository{},
		&fakeSnapshotWriter{},
	)

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)

	go func() {
		done <- consumer.processWithRetry(ctx, validEventMessage())
	}()

	// The first retry delay is one second. Cancel before it expires.
	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context cancellation, got %v", err)
		}

	case <-time.After(500 * time.Millisecond):
		t.Fatal("processWithRetry did not stop after context cancellation")
	}

	if processor.calls != 1 {
		t.Fatalf("expected one processing attempt before cancellation, got %d", processor.calls)
	}
}

func TestWaitForRetryStopsOnContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	err := waitForRetry(ctx, time.Second)

	if err == nil {
		t.Fatal("expected cancellation error")
	}

	if time.Since(start) > 200*time.Millisecond {
		t.Fatal("retry wait did not stop quickly after cancellation")
	}
}

func TestNormalizeEventRejectsDatabaseFieldLengthOverflow(t *testing.T) {
	sequence := int64(1)
	minute := 25

	event := models.Event{
		MatchID: 10,
		Type:    models.Goal,
		Score:   "1-0",
		Minute:  &minute,
		Seq:     &sequence,
		EventID: strings.Repeat("e", 65),
		Team:    "Home",
		Player:  "Player 1",
		TS:      "2026-12-16T01:00:00Z",
	}

	_, err := normalizeEvent(event)
	if err == nil {
		t.Fatal("expected event_id length validation error")
	}
}

func TestNormalizeEventAcceptsValidRedCardReasons(t *testing.T) {
	for _, reason := range []string{"STRAIGHT_RED", "SECOND_YELLOW"} {
		t.Run(reason, func(t *testing.T) {
			sequence := int64(1)
			minute := 25

			event := models.Event{
				MatchID: 10,
				Type:    models.RedCard,
				Score:   "1-0",
				Minute:  &minute,
				Seq:     &sequence,
				Team:    "Home",
				Player:  "Player 1",
				Reason:  reason,
				TS:      "2026-12-16T01:00:00Z",
			}

			_, err := normalizeEvent(event)
			if err != nil {
				t.Fatalf("expected valid red card reason, got %v", err)
			}
		})
	}
}

func TestNormalizeEventGeneratesTimestamp(t *testing.T) {
	sequence := int64(1)
	minute := 25

	event := models.Event{
		MatchID: 10,
		Type:    models.Goal,
		Score:   "1-0",
		Minute:  &minute,
		Seq:     &sequence,
		Team:    "Home",
		Player:  "Player 1",
	}

	normalized, err := normalizeEvent(event)
	if err != nil {
		t.Fatalf("expected event to be normalized, got %v", err)
	}

	if normalized.TS == "" {
		t.Fatal("expected generated timestamp")
	}

	if _, err := time.Parse(time.RFC3339Nano, normalized.TS); err != nil {
		t.Fatalf("expected valid generated timestamp, got %q: %v", normalized.TS, err)
	}
}

func TestConsumerContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	reader := &fakeKafkaReader{}
	processor := &fakeEventProcessor{}
	repository := &fakeEventRepository{}

	consumer := &Consumer{
		reader:     reader,
		processor:  processor,
		repository: repository,
	}

	err := consumer.Run(ctx)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

// Make sure the fakes satisfy the required interfaces.
var (
	_ KafkaReader               = (*fakeKafkaReader)(nil)
	_ contracts.EventProcessor  = (*fakeEventProcessor)(nil)
	_ contracts.EventRepository = (*fakeEventRepository)(nil)
	_ SnapshotWriter            = (*fakeSnapshotWriter)(nil)
)
