package database

import (
	"context"
	"testing"

	"github.com/MEKA8545/remontada-livescore/backend/internal/contracts"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
)

type fakeSaver struct {
	err   error
	saved []models.MatchState
}

func (f *fakeSaver) SaveSnapshot(_ context.Context, m models.MatchState) error {
	if f.err != nil {
		return f.err
	}
	f.saved = append(f.saved, m)
	return nil
}

func TestWriterCoalescesAndIgnoresStale(t *testing.T) {
	f := &fakeSaver{}
	w := NewSnapshotWriter(f, 0)
	w.Add(state(5, 1, "1-0", models.Live))
	w.Add(state(9, 1, "2-0", models.Live))
	w.Add(state(3, 7, "0-0", models.HalfTime))
	if err := w.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(f.saved) != 1 {
		t.Fatalf("saved %d times, want 1", len(f.saved))
	}
	if got := f.saved[0]; got.Score != "2-0" || got.Status != models.HalfTime {
		t.Fatalf("got %s %s", got.Score, got.Status)
	}
}

func TestWriterRetriesOnlyTemporaryErrors(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want int
	}{{contracts.ErrUnavailable, 1}, {contracts.ErrNotFound, 0}, {ErrRejected, 0}} {
		f := &fakeSaver{err: tc.err}
		w := NewSnapshotWriter(f, 0)
		w.Add(state(1, 1, "0-0", models.Live))
		if w.Flush(context.Background()) == nil {
			t.Fatal("want error")
		}
		f.err = nil
		if err := w.Flush(context.Background()); err != nil {
			t.Fatal(err)
		}
		if len(f.saved) != tc.want {
			t.Errorf("%v: saved %d, want %d", tc.err, len(f.saved), tc.want)
		}
	}
}
