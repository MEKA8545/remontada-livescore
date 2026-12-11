package cache

import (
	"fmt"
	"strconv"
)

const IDsKey = "matches:ids"
const LiveKey = "matches:live"

func MatchKey(id int64) string  { return "match:" + strconv.FormatInt(id, 10) }
func EventsKey(id int64) string { return MatchKey(id) + ":events" }
func SeenKey(id int64) string   { return MatchKey(id) + ":seen" }
func Keys(id int64) []string {
	return []string{MatchKey(id), EventsKey(id), SeenKey(id), IDsKey, LiveKey}
}

// All members have ZSET score 0. JSON whitespace pads the leading numeric seq
// to 19 characters so lexicographic order is exact across the full int64 range.
// This avoids the IEEE-754 precision limit of numeric sorted-set scores.
func seqPrefix(seq int64) string { return fmt.Sprintf(`{"seq":%19d,`, seq) }
