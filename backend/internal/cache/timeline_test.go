package cache

import (
	"encoding/json"
	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
	"math"
	"sort"
	"testing"
)

func TestTimelineMemberFullInt64Ordering(t *testing.T) {
	seqs := []int64{math.MaxInt64, 11, 1, 9007199254740993, 9007199254740992, 9, 10}
	var vals []string
	for _, s := range seqs {
		v, e := TimelineMember(models.TimelineEvent{Seq: s, EventID: "id", Type: models.Kickoff, Score: "0-0", TS: "2026-12-10T00:00:00Z"})
		if e != nil {
			t.Fatal(e)
		}
		vals = append(vals, v)
	}
	sort.Strings(vals)
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	for i, v := range vals {
		var ev models.TimelineEvent
		if e := json.Unmarshal([]byte(v), &ev); e != nil || ev.Seq != seqs[i] {
			t.Fatalf("bad member %s: %v", v, e)
		}
	}
}
func TestRecoverLateCardsAndSnapshot(t *testing.T) {
	m := models.MatchState{MatchView: models.MatchView{ScoreView: models.ScoreView{MatchID: 1, HomeTeam: "A", AwayTeam: "B", Score: "3-2", Minute: 80, Status: models.Live}, StartTime: "2026-12-10T00:00:00Z", UpdatedAt: "2026-12-10T01:20:00Z"}, LastSeq: 100, StatusSeq: 1}
	kick := models.TimelineEvent{EventID: "k", Seq: 1, Type: models.Kickoff, Score: "0-0", TS: m.StartTime}
	card := models.TimelineEvent{EventID: "c", Seq: 15, Type: models.RedCard, Score: "1-0", Minute: 15, Team: "away", Player: "P", Reason: "SECOND_YELLOW", TS: m.StartTime}
	out, _, ids, e := reconcile(m, []models.TimelineEvent{card, kick, card})
	if e != nil {
		t.Fatal(e)
	}
	if out.Score != "3-2" || out.LastSeq != 100 || out.Cards.Away.Yellow != 1 || out.Cards.Away.Red != 1 || len(ids) != 2 {
		t.Fatalf("bad recovery %+v", out)
	}
	if _, _, _, e = reconcile(m, []models.TimelineEvent{card}); e == nil {
		t.Fatal("accepted missing status history")
	}
}
