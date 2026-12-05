# API implementation checklist
The original course description remains authoritative. Do not alter public paths or wire formats. See shared models for starter definitions.

| Method | Path (prefix /api/v1) | Success | Owner |
| --- | --- | --- | --- |
| POST | /matches | 201 | A |
| GET | /matches | 200 | A |
| GET | /matches/{match_id} | 200 | A |
| GET | /matches/{match_id}/score | 200 | C |
| GET | /matches/{match_id}/events | 200 | A |
| POST | /events | 202 | B |
| POST | /events/batch | 202 | B |
| GET | /health | 200 | D |
| GET | /stats | 200 | A |

JSON UTF-8; UTC ISO 8601 timestamps (missing timezone means UTC). Score is home-away string; minute is 0–150. Create starts scheduled, 0-0, minute zero. Lists: status all/live/scheduled/finished, default limit 50 (1–500), offset 0+, sorted by match_id. Live includes half time. Timeline uses after_seq and limit (defaults 0 and 100), ordered by seq; excludes SCORE_UPDATE. Refresh full timeline periodically if late events may fall below the current cursor. Empty lists should serialize as [].

Errors: JSON status=error, code, message. Use 400 VALIDATION_ERROR/INVALID_JSON/INVALID_BODY, 404 MATCH_NOT_FOUND, 409 MATCH_ALREADY_EXISTS, 413 BATCH_TOO_LARGE, 422 INVALID_EVENT/INVALID_SCORE/INVALID_MINUTE/INVALID_TEAM/INVALID_SEQ, 503 UNAVAILABLE as applicable. Final API must replace development 501 stubs and normalize routing errors where relevant.

Batch max 5000; publish valid entries even when others fail validation; report accepted/rejected and first ten error entries with input indices. HTTP 202 means acknowledged Kafka publish, not already applied.

Kafka topic match_updates, key string match_id, Event JSON; 12 partitions recommended, acks=1, linger 5 ms, LZ4, consumer group score-consumer. Legacy type defaults SCORE_UPDATE; absent seq uses arrival order; fill missing ts. Score/minute and status each track independent last sequence. Count unique late cards even if state is stale. Second yellow increments both yellow and red. Never store SCORE_UPDATE in timeline.

Redis key plan: match:{id} hash with score/minute/status, last_seq/status_seq, team and card state; match:{id}:events sorted timeline (zset recommended); match:{id}:seen event IDs; matches:ids all matches; matches:live live/half-time. Per-match keys expire 24h after FINISHED, global sets no TTL. Apply atomically. Cache miss fallback to SQL and repopulate without a race.

Persist timeline with unique event_id; coalesce match snapshots roughly once per second. Health checks all three dependencies. Stats must cover both processes. The course's 100k events/s is an illustrative batching example, not a confirmed mandatory target.
