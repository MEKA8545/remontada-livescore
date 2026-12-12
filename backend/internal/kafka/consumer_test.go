package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	kafkago "github.com/segmentio/kafka-go"
)

// Fake Kafka reader
type fakeKafkaReader struct {
	message     kafkago.Message
	commitCount int
	fetchCount  int
	committed   chan struct{}
	mu          sync.Mutex
}

func newFakeKafkaReader(message kafkago.Message) *fakeKafkaReader {
	return &fakeKafkaReader{
		message:   message,
		committed: make(chan struct{}, 1),
	}
}

func (f *fakeKafkaReader) FetchMessage(
	ctx context.Context,
) (kafkago.Message, error) {
	f.mu.Lock()

	if f.fetchCount == 0 {
		f.fetchCount++
		message := f.message
		f.mu.Unlock()
		return message, nil
	}

	f.mu.Unlock()

	<-ctx.Done()
	return kafkago.Message{}, ctx.Err()
}

func (f *fakeKafkaReader) CommitMessages(
	ctx context.Context,
	messages ...kafkago.Message,
) error {
	f.mu.Lock()
	f.commitCount++
	f.mu.Unlock()

	f.committed <- struct{}{}
	return nil
}

func (f *fakeKafkaReader) Close() error {
	return nil
}

// Fake processor
type fakeEventProcessor struct {
	err         error
	calls       int
	stateChange bool
	mu          sync.Mutex
}

func (f *fakeEventProcessor) Apply(
	ctx context.Context,
	event models.NormalizedEvent,
) (models.ApplyResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.calls++

	if f.err != nil {
		return models.ApplyResult{}, f.err
	}

	return models.ApplyResult{
		StateChanged: f.stateChange,
	}, nil
}

// Fake repository
type fakeEventRepository struct {
	saveEventErr    error
	saveSnapshotErr error
	savedEvents     int
	savedSnapshots  int
}

func (f *fakeEventRepository) SaveEvent(
	ctx context.Context,
	event models.NormalizedEvent,
) error {
	f.savedEvents++
	return f.saveEventErr
}

func (f *fakeEventRepository) SaveSnapshot(
	ctx context.Context,
	state models.MatchState,
) error {
	f.savedSnapshots++
	return f.saveSnapshotErr
}

func validKafkaMessage() kafkago.Message {
	event := models.Event{
		MatchID: 10,
		Type:    models.ScoreUpdate,
		Score:   "1-0",
		EventID: "event-1",
	}

	minute := 25
	seq := int64(1)

	event.Minute = &minute
	event.Seq = &seq
	event.TS = "2026-12-12T15:00:00Z"

	value, _ := json.Marshal(event)

	return kafkago.Message{
		Key:   []byte("10"),
		Value: value,
	}
}

func TestConsumerProcessMessageSuccess(t *testing.T) {
	processor := &fakeEventProcessor{}
	repository := &fakeEventRepository{}

	consumer := &Consumer{
		processor:  processor,
		repository: repository,
	}

	err := consumer.processMessage(
		context.Background(),
		validKafkaMessage(),
	)

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if processor.calls != 1 {
		t.Fatalf("expected processor to be called once, got %d", processor.calls)
	}

	// SCORE_UPDATE should not be saved in the timeline.
	if repository.savedEvents != 0 {
		t.Fatalf("expected no timeline event, got %d", repository.savedEvents)
	}
}

func TestConsumerInvalidJSON(t *testing.T) {
	consumer := &Consumer{
		processor:  &fakeEventProcessor{},
		repository: &fakeEventRepository{},
	}

	message := kafkago.Message{
		Value: []byte(`invalid json`),
	}

	err := consumer.processMessage(context.Background(), message)

	if err == nil {
		t.Fatal("expected JSON decoding error")
	}
}

func TestConsumerProcessorFailure(t *testing.T) {
	processor := &fakeEventProcessor{
		err: errors.New("processor failed"),
	}

	repository := &fakeEventRepository{}

	consumer := &Consumer{
		processor:  processor,
		repository: repository,
	}

	err := consumer.processMessage(
		context.Background(),
		validKafkaMessage(),
	)

	if err == nil {
		t.Fatal("expected processor error")
	}

	if repository.savedEvents != 0 {
		t.Fatal("event should not be saved after processor failure")
	}
}

func TestConsumerSaveEventFailure(t *testing.T) {
	event := models.Event{
		MatchID: 10,
		Type:    models.Goal,
		Score:   "1-0",
		Team:    "home",
		EventID: "event-2",
	}

	minute := 25
	seq := int64(2)
	event.Minute = &minute
	event.Seq = &seq
	event.TS = "2026-12-12T15:00:00Z"

	value, _ := json.Marshal(event)

	processor := &fakeEventProcessor{}

	repository := &fakeEventRepository{
		saveEventErr: errors.New("database failed"),
	}

	consumer := &Consumer{
		processor:  processor,
		repository: repository,
	}

	err := consumer.processMessage(
		context.Background(),
		kafkago.Message{Value: value},
	)

	if err == nil {
		t.Fatal("expected repository error")
	}
}

func TestConsumerSaveSnapshotFailure(t *testing.T) {
	processor := &fakeEventProcessor{
		stateChange: true,
	}

	repository := &fakeEventRepository{
		saveSnapshotErr: errors.New("snapshot failed"),
	}

	consumer := &Consumer{
		processor:  processor,
		repository: repository,
	}

	err := consumer.processMessage(
		context.Background(),
		validKafkaMessage(),
	)

	if err == nil {
		t.Fatal("expected snapshot error")
	}

	if repository.savedSnapshots != 1 {
		t.Fatalf(
			"expected one snapshot attempt, got %d",
			repository.savedSnapshots,
		)
	}
}

func TestConsumerCommitAfterSuccessfulProcessing(t *testing.T) {
	reader := newFakeKafkaReader(validKafkaMessage())
	processor := &fakeEventProcessor{}
	repository := &fakeEventRepository{}

	consumer := NewConsumerWithReader(
		reader,
		processor,
		repository,
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)

	go func() {
		done <- consumer.Run(ctx)
	}()

	select {
	case <-reader.committed:
		// Message was committed after successful processing.
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("message was not committed")
	}

	cancel()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("consumer did not stop after cancellation")
	}

	reader.mu.Lock()
	commitCount := reader.commitCount
	reader.mu.Unlock()

	if commitCount != 1 {
		t.Fatalf("expected 1 commit, got %d", commitCount)
	}
}

func TestConsumerDoesNotCommitAfterProcessingFailure(t *testing.T) {
	reader := newFakeKafkaReader(validKafkaMessage())

	processor := &fakeEventProcessor{
		err: errors.New("temporary processor failure"),
	}

	repository := &fakeEventRepository{}

	consumer := NewConsumerWithReader(
		reader,
		processor,
		repository,
	)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() {
		done <- consumer.Run(ctx)
	}()

	// Wait until the processor receives the message.
	deadline := time.After(3 * time.Second)

	for {
		processor.mu.Lock()
		calls := processor.calls
		processor.mu.Unlock()

		if calls > 0 {
			break
		}

		select {
		case <-deadline:
			cancel()
			t.Fatal("processor was not called")
		case <-time.After(10 * time.Millisecond):
		}
	}

	cancel()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("consumer did not stop after cancellation")
	}

	reader.mu.Lock()
	commitCount := reader.commitCount
	reader.mu.Unlock()

	if commitCount != 0 {
		t.Fatalf("expected no commit, got %d", commitCount)
	}
}
