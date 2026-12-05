# Architecture and ownership

```text
Browser / simulator ---> HTTP API :8000
                           |  read/create -> Redis + PostgreSQL
                           |  ingest -> Kafka (match_updates)
                                         |
                                  Consumer worker
                                         |
                                   Redis processor
                                         |
                            PostgreSQL event + snapshots
```

API and consumer are separate Go executables in one module. The consumer acknowledges Kafka offsets only after the required processing and persistence handoff is safe; coordinate retry/restart behavior. Redis is the hot path. PostgreSQL persists timeline events and coalesced snapshots. Rehydrate cache without overwriting newer state; restore deduplication and both sequence groups when required. Cross-process stats use a shared metrics store.

## Module ownership
| Group | Primary files |
| --- | --- |
| A API and integration | cmd/api, handlers/matches.go, timeline.go, stats.go, metrics, server composition |
| B Kafka and ingestion | cmd/consumer, internal/kafka, handlers/events.go |
| C Redis and processing | internal/cache, internal/processor, handlers/score.go |
| D SQL and infrastructure | internal/database, database, Dockerfiles, docker-compose.yml, handlers/health.go |
| E UI and UX | frontend, browser tests and demo scenarios |

Paths inside Go module are under backend/. Shared models and contracts are reviewed by all; do not change public JSON or routes. The owner of a package writes its tests. Shared Go dependency changes and composition-root wiring must be coordinated (avoid simultaneous changes to go.mod or main.go).

## Parallel start
A can inject in-memory fakes into handlers. B can inject a fake EventProcessor and EventRepository. C can feed normalized fixtures without Kafka. D can test queries with seeded matches and events; prioritize Compose early. E can build against static JSON mocks before real APIs. Review contracts first; the internal signatures are proposed, not course-mandated. Test a one-match vertical slice by day 4–5, core by day 7, integration by day 10–11 and reserve last days for testing.

## Boundary decisions to agree
B/C coordinate server-assigned sequence IDs for legacy events and event IDs for reliable retry; preserve wire compatibility and use a concurrency-safe per-match strategy. C/D agree on durable timeline idempotency, snapshot freshness, Redis rehydration, and offset commit ordering; a Redis duplicate must not prevent a failed SQL insert from being retried. A/B/C agree on counter semantics and shared metrics. D uses a PostgreSQL-compatible schema rather than the MySQL-style syntax in the example.
