package database

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
)

type SnapshotSaver interface {
	SaveSnapshot(context.Context, models.MatchState) error
}

type SnapshotWriter struct {
	saver    SnapshotSaver
	interval time.Duration

	flushMu sync.Mutex
	mu      sync.Mutex
	pending map[int64]models.MatchState
}

func NewSnapshotWriter(saver SnapshotSaver, interval time.Duration) *SnapshotWriter {
	if interval <= 0 {
		interval = time.Second
	}
	return &SnapshotWriter{saver: saver, interval: interval, pending: map[int64]models.MatchState{}}
}

func (w *SnapshotWriter) Add(m models.MatchState) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if old, ok := w.pending[m.MatchID]; ok {
		m = merge(old, m)
	}
	w.pending[m.MatchID] = m
}

func merge(a, b models.MatchState) models.MatchState {
	out := a
	if b.LastSeq > a.LastSeq {
		out.Score, out.Minute, out.LastSeq = b.Score, b.Minute, b.LastSeq
	}
	if b.StatusSeq > a.StatusSeq {
		out.Status, out.StatusSeq = b.Status, b.StatusSeq
		out.FinishedAt = b.FinishedAt
	} else if b.StatusSeq == a.StatusSeq && out.Status == models.Finished && out.FinishedAt.IsZero() {
		out.FinishedAt = b.FinishedAt
	}
	if out.Status != models.Finished {
		out.FinishedAt = time.Time{}
	}
	out.Cards.Home.Yellow = max(a.Cards.Home.Yellow, b.Cards.Home.Yellow)
	out.Cards.Home.Red = max(a.Cards.Home.Red, b.Cards.Home.Red)
	out.Cards.Away.Yellow = max(a.Cards.Away.Yellow, b.Cards.Away.Yellow)
	out.Cards.Away.Red = max(a.Cards.Away.Red, b.Cards.Away.Red)
	at, errA := parseTime(a.UpdatedAt)
	bt, errB := parseTime(b.UpdatedAt)
	if errB == nil && (errA != nil || bt.After(at)) {
		out.UpdatedAt = b.UpdatedAt
	}
	return out
}

func (w *SnapshotWriter) Flush(ctx context.Context) error {
	w.flushMu.Lock()
	defer w.flushMu.Unlock()

	w.mu.Lock()
	batch := w.pending
	w.pending = map[int64]models.MatchState{}
	w.mu.Unlock()

	var errs []error
	for id, m := range batch {
		if err := w.saver.SaveSnapshot(ctx, m); err != nil {
			errs = append(errs, fmt.Errorf("match %d: %w", id, err))

			if !errors.Is(err, contracts.ErrNotFound) && !errors.Is(err, ErrRejected) {
				w.Add(m)
			}
		}
	}
	return errors.Join(errs...)
}

func (w *SnapshotWriter) Run(ctx context.Context) {
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			w.flushAndLog(ctx)
		case <-ctx.Done():
			last, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			w.flushAndLog(last)
			return
		}
	}
}

func (w *SnapshotWriter) flushAndLog(ctx context.Context) {
	if err := w.Flush(ctx); err != nil {
		log.Printf("snapshot flush: %v", err)
	}
}
