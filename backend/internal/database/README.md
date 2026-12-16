# Module D — PostgreSQL

`Store` implements `MatchRepository`, `TimelineReader`, `EventRepository` and `HealthChecker`.

## For the consumer (Module B)

1. Apply the event in Redis.
2. Call `store.SaveEvent` for every timeline event, **also when Redis says duplicate**
   (an earlier SQL insert may have failed). Retry on `contracts.ErrUnavailable`.
3. Only then call `writer.Add(result.State)`. Start `go writer.Run(ctx)` once.
4. Before committing Kafka offsets call `writer.Flush(ctx)` and commit only if it returns nil.
   If it returns `ErrNotFound` or `ErrRejected`, that match was dropped: log it, do not retry.

`event_id` is limited to 64 characters and team/player names to 80; longer values give `ErrRejected`.
