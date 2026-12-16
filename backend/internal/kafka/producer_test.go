package kafka

import (
	"context"
	"errors"
	"testing"

	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	kafkago "github.com/segmentio/kafka-go"
)

type fakeKafkaWriter struct {
	messages   []kafkago.Message
	writeCalls int
	writeErr   error
	closeCalls int
}

func (f *fakeKafkaWriter) WriteMessages(
	ctx context.Context,
	messages ...kafkago.Message,
) error {
	f.writeCalls++
	f.messages = append(f.messages, messages...)
	return f.writeErr
}

func (f *fakeKafkaWriter) Close() error {
	f.closeCalls++
	return nil
}

func TestProducerPublishBatchSuccess(t *testing.T) {
	writer := &fakeKafkaWriter{}
	producer := newProducerWithWriter(writer)

	events := []models.Event{
		{MatchID: 10},
		{MatchID: 20},
	}

	results := producer.PublishBatch(context.Background(), events)

	if writer.writeCalls != 1 {
		t.Fatalf("expected 1 WriteMessages call, got %d", writer.writeCalls)
	}

	if len(writer.messages) != 2 {
		t.Fatalf("expected 2 messages, got %d", len(writer.messages))
	}

	if len(results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(results))
	}

	for i, err := range results {
		if err != nil {
			t.Errorf("expected event %d to succeed, got %v", i, err)
		}
	}

	if string(writer.messages[0].Key) != "10" {
		t.Errorf("expected first key to be 10, got %s", writer.messages[0].Key)
	}

	if string(writer.messages[1].Key) != "20" {
		t.Errorf("expected second key to be 20, got %s", writer.messages[1].Key)
	}
}

func TestProducerSkipsInvalidEvents(t *testing.T) {
	writer := &fakeKafkaWriter{}
	producer := newProducerWithWriter(writer)

	events := []models.Event{
		{MatchID: 10},
		{MatchID: 0},
		{MatchID: 20},
	}

	results := producer.PublishBatch(context.Background(), events)

	if writer.writeCalls != 1 {
		t.Fatalf("expected 1 WriteMessages call, got %d", writer.writeCalls)
	}

	if len(writer.messages) != 2 {
		t.Fatalf("expected 2 valid messages, got %d", len(writer.messages))
	}

	if results[0] != nil {
		t.Errorf("expected first event to succeed, got %v", results[0])
	}

	if results[1] == nil {
		t.Error("expected invalid event to return an error")
	}

	if results[2] != nil {
		t.Errorf("expected third event to succeed, got %v", results[2])
	}
}

func TestProducerHandlesPartialWriteErrors(t *testing.T) {
	writer := &fakeKafkaWriter{
		writeErr: kafkago.WriteErrors{
			nil,
			errors.New("broker unavailable"),
		},
	}

	producer := newProducerWithWriter(writer)

	events := []models.Event{
		{MatchID: 10},
		{MatchID: 20},
	}

	results := producer.PublishBatch(context.Background(), events)

	if results[0] != nil {
		t.Errorf("expected first event to succeed, got %v", results[0])
	}

	if results[1] == nil {
		t.Error("expected second event to fail")
	}
}

func TestProducerHandlesGeneralWriteError(t *testing.T) {
	writer := &fakeKafkaWriter{
		writeErr: errors.New("Kafka unavailable"),
	}

	producer := newProducerWithWriter(writer)

	events := []models.Event{
		{MatchID: 10},
		{MatchID: 20},
	}

	results := producer.PublishBatch(context.Background(), events)

	for i, err := range results {
		if err == nil {
			t.Errorf("expected event %d to fail", i)
		}
	}
}

func TestProducerHandlesNilWriter(t *testing.T) {
	producer := newProducerWithWriter(nil)

	results := producer.PublishBatch(
		context.Background(),
		[]models.Event{{MatchID: 10}},
	)

	if len(results) != 1 || results[0] == nil {
		t.Fatal("expected an error for an uninitialized writer")
	}
}

func TestProducerClose(t *testing.T) {
	writer := &fakeKafkaWriter{}
	producer := newProducerWithWriter(writer)

	if err := producer.Close(); err != nil {
		t.Fatalf("unexpected close error: %v", err)
	}

	if writer.closeCalls != 1 {
		t.Errorf("expected 1 Close call, got %d", writer.closeCalls)
	}
}

func TestProducerEmptyBatch(t *testing.T) {
	writer := &fakeKafkaWriter{}
	producer := newProducerWithWriter(writer)

	results := producer.PublishBatch(context.Background(), nil)

	if len(results) != 0 {
		t.Errorf("expected empty results, got %d", len(results))
	}

	if writer.writeCalls != 0 {
		t.Errorf("expected no WriteMessages calls, got %d", writer.writeCalls)
	}
}

func TestProducerMapsPartialErrorsToOriginalIndexes(t *testing.T) {
	writer := &fakeKafkaWriter{
		writeErr: kafkago.WriteErrors{
			nil,
			errors.New("broker unavailable"),
		},
	}

	producer := newProducerWithWriter(writer)

	events := []models.Event{
		{MatchID: 10},
		{MatchID: 0},
		{MatchID: 20},
	}

	results := producer.PublishBatch(context.Background(), events)

	if results[0] != nil {
		t.Errorf("expected first event to succeed, got %v", results[0])
	}

	if results[1] == nil {
		t.Error("expected second event to fail validation")
	}

	if results[2] == nil {
		t.Error("expected third event to fail publishing")
	}

	if writer.writeCalls != 1 {
		t.Errorf("expected 1 write call, got %d", writer.writeCalls)
	}
}
