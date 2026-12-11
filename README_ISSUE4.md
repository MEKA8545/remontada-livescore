# Remontada LiveScore — Issue #4 implementation package

Scope: Redis cache, timeline, atomic event processor and score handler. Prepared against the `main` scaffold reviewed in this conversation and the official `docs/365-scores-description.md` contract. This is AI-assisted code for review, testing and adaptation by the student; follow the instructor's policy on AI assistance. No GitHub writes or commits were made. No shared files, go.mod, existing handlers, DB schema, Kafka code or composition root are overwritten by this archive.

## Install / apply on Windows

1. Open Docker Desktop; run `docker start remontada-redis-dev` and `docker exec -it remontada-redis-dev redis-cli ping` (expect `PONG`).
2. Extract this archive into a **separate** folder first (e.g. `E:\IoT\issue4-review`). Inspect the files; compare with any local or team work before copying. In PowerShell:

```powershell
cd E:\IoT\remontada-livescore
git status
git branch --show-current
```

The intended branch is `feature/4-redis-processing`. Do not overwrite existing changes. Copy the files inside `backend/internal/` from the extracted archive to the same paths in your repository. Do not copy a whole replacement `backend` directory; merge only the new files. If a file already exists, compare it before replacing it. The package is designed against the shared contracts fetched during this session, not unpushed local edits.

3. Add the dependency from the actual Go module directory. The version below has a go.mod declaring Go 1.18, compatible with the scaffold's Go 1.22. If your team has already pinned a compatible v9 release, coordinate rather than downgrade it.

```powershell
cd E:\IoT\remontada-livescore\backend
go get github.com/redis/go-redis/v9@v9.12.1
go mod tidy
go build ./...
go test -count=1 ./...
```

Review go.mod and go.sum changes. The real Redis tests skip unless REDIS_TEST_URL is set. Run them against **a disposable nonzero logical DB** in the existing standalone Redis container (DB 15 here); do not point them at production or another team's test DB:

```powershell
$env:REDIS_TEST_URL = "redis://127.0.0.1:6379/15"
go test -count=1 -v ./internal/cache ./internal/processor ./internal/handlers
Remove-Item Env:REDIS_TEST_URL
```

Expect four processor integration test groups to run, not SKIP. They use isolated match IDs and remove their own keys and index memberships; no FLUSHALL or FLUSHDB. If a test fails, send the full output for debugging before committing. `go test ./...` also checks unrelated team code if present. Optional race detector on a supported Go environment with C compiler: `go test -race -count=1 ./internal/...` while REDIS_TEST_URL is set.

## File map / review stages

| Stage | Paths | Review |
| --- | --- | --- |
| Connection and keys | `internal/cache/redis.go`, `keys.go` | shared client; addresses; configuration; key design |
| Cache | `internal/cache/match.go`, `restore_script.go`, `timeline.go`, `timeline_test.go` | hash encode/decode, membership, restore, full history, ordering |
| Processor | `internal/processor/processor.go`, `apply_event.lua`, `processor_test.go` | validation, atomic event processing, sequence, cards, TTL |
| Score API | `internal/handlers/score.go`, `score_test.go` | cache hit, DB miss, stale DB race, errors, response shape |

The cache stage files depend on each other. Apply complete buildable groups, not individual files that leave interface assertions unresolved. Commit only after meaningful changes that you actually review, understand and test; do not simulate historical incremental work or conceal AI assistance. The entire archive can be used as one reviewable patch if that reflects the actual work. Instructor PR naming: `name_#4` (confirm your exact assigned issue before submission).

## Design

- `match:<id>` hash includes required fields. Three internal fields (`_timeline_ready`, `_timeline_count`, `_expires_at_ms`) track safe recovery, partial metadata loss and the original finished expiry. They are not exposed in HTTP JSON.
- `match:<id>:events`: ZSET of valid JSON members. All numeric Redis scores are zero; each member starts with `{"seq":` followed by a space-padded 19-column integer. Redis lexicographic order equals numeric `seq` order, including values larger than 2^53. `ZRANGEBYLEX` implements exclusive `after_seq`; ties are deterministic by the remaining JSON. Do not insert normal numeric-score members into this set; the representation is part of module C's internal contract. The course contract requires ordered JSON, not a specific numeric ZSET score. `SCORE_UPDATE` is omitted.
- `match:<id>:seen`: event IDs. `matches:ids` and `matches:live`: global sets, no TTL. `LIVE` includes `HALF_TIME`.
- A Lua script applies one event and returns a consistent resulting snapshot and flags, so concurrent read/compare/write does not race. Exact integer sequences are compared as canonical decimal strings; score/minute and status have separate sequence counters. A repeated timeline ID does not mutate any state; a unique late card increments counts; SECOND_YELLOW increments both counters. A unique late timeline event is considered applied even when score/status are stale. `StateChanged` and `TimelineAdded` distinguish those cases. A stale SCORE_UPDATE returns `Stale=true`. Consumer metrics owner should increment applied for `!Duplicate && !Stale`, and duplicate/stale counters accordingly, once per processing result. No metrics implementation is duplicated here.
- The finished expiry is calculated once from Redis server time at the transition to FINISHED. All existing per-match keys receive the same absolute deadline; late events do not extend it. A higher status sequence that changes status away from FINISHED clears expiry per the independent sequence rule. Global sets do not expire. Expired finished matches are returned from DB without resurrecting the expired cache, an explicit interpretation of the 24-hour retention rule; confirm with A/D/instructor if the intended contract requires re-caching old matches for another period.
- The code uses one single-instance `*redis.Client`; not Redis Cluster. Multi-key Lua touches global sets and per-match keys in one atomic operation, which would require a redesigned key strategy for cluster slots. Set production memory policy appropriately (recommended noeviction for active state, with capacity monitoring) and do not manually delete individual keys.
- Lua does not provide rollback on runtime errors; type checks, numeric counter checks, input validation and partial-loss checks are included. Out-of-memory/corrupt-state failures or process crashes still require an operational recovery policy; this is not an exactly-once distributed transaction with PostgreSQL/Kafka.

## Integration contract with teammates

A (API composition) owns `cmd/api/main.go` and actual router assembly. Example only; `db` must be a real implementation provided by D:

```go
client, err := cache.NewClient(cfg.RedisAddr)
if err != nil { /* handle configuration error */ }
// At application startup, Ping with a bounded context and handle errors.
// Close client on graceful shutdown, not after each request.
store := cache.New(client)
eventProcessor := processor.New(client)
scoreHandler := handlers.NewScoreHandler(store, db)
// Set server.Handlers.GetScore = scoreHandler and wire other owners' handlers.
```

- After a genuinely new match is created durably, A calls `store.RestoreMatch(ctx, initialState)` (zero scores/counters/sequences and SCHEDULED). Do not use this method to assert that a lagging DB row is newly created. DB reads that do not supply history should use `RestoreScoreSnapshot` instead. `GetMatch` returns `contracts.ErrNotFound` for missing cache hash, not necessarily unknown match in DB. A should consult DB on cache misses. `MatchExists` reads the global ID index; if index is absent/not rebuilt, DB must be consulted. `ListMatches` sorts and filters cached states; it refuses an incomplete result if an indexed hash is missing, so A should fall back to DB or merge with cache. Following a full Redis restart, A/D must rebuild or consult the durable index, since an empty set alone cannot distinguish no matches from cache loss. The current listing is simple and not a snapshot-isolated or load-optimized global query.
- B (Kafka consumer) calls `eventProcessor.Apply(ctx, normalizedEvent)`. For timeline events, generate a stable `event_id` BEFORE publication when missing, and use that same ID in durable writes; the processor's fallback `legacy:<match_id>:<seq>` is deterministic but B must use the identical value or normalize earlier. The consumer owns normalization (legacy defaults, validation and stable sequence assignment), durable writes, acknowledgments, retries and metrics. Do not blindly retry non-idempotent external writes. Coordinate offsets and persistence so acknowledged events are not lost across Redis/DB crashes. If `ErrNotFound` or `ErrRecoveryRequired` occurs, recover the complete state before retrying rather than acknowledging the event as applied.
- D (PostgreSQL) must implement `cache.RecoveryLoader`: `LoadMatchRecovery(context.Context, int64) (cache.Recovery, error)` returning snapshot, both sequence groups, complete unique timeline, and actual durable `FinishedAt` (server transition time). The official SQL example lacks `status_seq` and `finished_at`; coordinate persistence of both. Read snapshot and events consistently. The cache reconstructs card totals and folds newer timeline score/status into a coalesced snapshot, but SCORE_UPDATE events absent from DB cannot be reconstructed beyond the latest durable snapshot without replay from Kafka. Snapshot/event durability and replay checkpoint are shared integration work, not solved by a Redis script. A missing `FinishedAt` falls back to snapshot updated_at (approximate; not sufficient for exact retention after recovery). A score-only fallback without the optional recovery loader safely restores readable data but marks it pending: processor/timeline refuse to use it until complete history is restored. When metadata is partially deleted, the processor refuses further writes; coordinate a quiesced, verified repair from DB/Kafka before removing damaged cache keys. Full recovery cannot overwrite a ready, potentially newer state; it also refuses a stale snapshot that would lower sequence/card counts of a pending state. The `RestoreWithEvents` method upgrades a pending state using the same complete recovery data.
- Timeline route owner A calls `store.ListEvents`, falls back to durable history on misses/unavailable recovery according to the shared contract. `GetScore` returns only the six ScoreView fields and the shared error envelope. It rereads Redis after a restore to prevent returning an older snapshot when a concurrent writer won.

## Verification performed in this environment

- Go formatting completed. Five pure unit-test groups passed in a temporary Go 1.23.2 harness using the reviewed model/interface/router shapes and a **stub of go-redis method signatures**, not the real client. Four live Redis test groups skipped because no server/dependency was available here.
- Lua scripts parsed with texluac. An additional local simulated Redis-command test (not a real Redis server) passed independent sequence updates, duplicate/late second-yellow behavior, stale snapshot rejection, fixed expiry and partial-loss detection.
- This environment has no Redis Server or Docker executable and DNS access to proxy.golang.org failed. The real module cannot be downloaded/compiled against the actual client here; the Windows commands above are required. There is no claim of real integration or throughput validation. Original simulator/watch/mock scripts were not available for end-to-end testing. The full API is still the responsibility of module integration; running the existing cmd/api without A's wiring can still return 501.
## Local verification

- Go build: Passed.
- Automated tests: 11/11 passed.
- Real Redis 7 integration tests: 4/4 passed.
- Processor tests repeated 50 times: Passed.
- Go vet: Passed.
- Manual event processing: Passed.
- Postman demo tests: 6/6 passed.
- Go race detector: Pending (C compiler unavailable).
- Full Kafka and PostgreSQL integration: Pending.