# Remontada LiveScore

**Real-time football scores and match-event processing** — FCIS IoT course project.

Remontada LiveScore is a working local development system for creating football matches, publishing live events, viewing scores and timelines, and observing processing statistics. It combines a Go REST API, Apache Kafka, Redis, PostgreSQL, and a responsive vanilla HTML/CSS/JavaScript interface.

> **Project status:** The core API → Kafka → consumer → Redis/PostgreSQL → frontend flow has been implemented and tested locally. This is a course/demo application, not a production-hardened public service. In particular, administrative endpoints have no authentication, concurrent event publication does not guarantee application in sequence order, and event metrics are best-effort rather than exactly-once.

## Architecture

```text
Browser (Nginx :8080) ───────► Go REST API (:8000)
       ▲                         │             │
       │ reads scores/stats      │             └──► PostgreSQL (matches, sequences)
       │                         │
       │                         └──► Kafka topic: match_updates
       │                                      │
       │                                Go Consumer
       │                                      │
       └────────────── Redis ◄──── atomic event processor
                               │              │
                               └──────────────┴──► PostgreSQL
                                      (timeline + snapshots)
```

- **Go API:** match creation and retrieval, health/stats, individual and batch event ingestion.
- **Kafka:** asynchronous event transport keyed by `match_id`.
- **Consumer + Redis processor:** applies score, status, and card updates atomically; detects duplicate and stale events.
- **PostgreSQL:** durable match states, timeline events, and sequence reservations.
- **Redis:** fast match/score reads, deduplication, timelines, and shared metrics.
- **Frontend:** live matches, match details/timeline, admin event publishing, analytics, and mock-data mode.

## Requirements

- Docker Desktop or Docker Engine with the Compose plugin.
- Git.
- **Go 1.23 or newer** for running tests/building outside Docker (Docker builds install Go in the build image).
- Free local ports: **8000** (API), **8080** (web), **5432** (PostgreSQL), **6379** (Redis), and **9092** (Kafka), unless you adjust the host-side mappings.

## Quick start (Docker Compose)

From the repository root:

**Windows PowerShell**

```powershell
Copy-Item .env.example .env
notepad .env
# Change POSTGRES_PASSWORD to a local development password before starting.
docker compose --profile app --profile consumer up -d --build

docker compose --profile app --profile consumer ps -a
curl.exe -i http://localhost:8000/api/v1/health
```

**macOS / Linux**

```bash
cp .env.example .env
# Edit .env and change POSTGRES_PASSWORD before starting.
docker compose --profile app --profile consumer up -d --build
docker compose --profile app --profile consumer ps -a
curl -i http://localhost:8000/api/v1/health
```

Then open:

- **Web application:** http://localhost:8080
- **API health:** http://localhost:8000/api/v1/health
- **API stats:** http://localhost:8000/api/v1/stats

The UI's normal deployment mode uses the relative `/api/v1` path routed by Nginx to the API. In the UI, select **REAL API** rather than **MOCK DATA** to view live backend data.

**If port 8080 is already in use:** change only the host-side web port in `docker-compose.yml` from `127.0.0.1:8080:80` to `127.0.0.1:8082:80` for your local environment, then open http://localhost:8082. The repository's default is 8080; the 8082 address is a local workaround, not an additional API route.

To start the backend without the web service, use:

```bash
docker compose --profile app --profile consumer up -d --build api consumer
```

To see logs:

```bash
docker compose logs --tail=80 api consumer web
```

To stop containers while **preserving** stored data:

```bash
docker compose --profile app --profile consumer down
```

**Do not use `docker compose down -v` unless you intentionally want to delete PostgreSQL, Redis, and Kafka data volumes.** Never commit `.env` or real credentials.

## Database initialization and upgrades

`database/init.sql` initializes PostgreSQL **only when the PostgreSQL data volume is first created**. It creates match storage, event history, and `match_sequence_allocations` for durable per-match sequence reservations.

If you have an existing database created before the sequence table was added, run the migration **once** from the repository root:

```powershell
Get-Content -Raw 'database/migrations/002_match_sequences.sql' | docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U app_user -d livescores
```

For macOS/Linux:

```bash
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U app_user -d livescores < database/migrations/002_match_sequences.sql
```

The script uses `CREATE TABLE IF NOT EXISTS`. It does not delete existing matches or volumes. Change the database name/user in the command if you customized `POSTGRES_DB`/`POSTGRES_USER` in `.env`.

## REST API

All routes use the `/api/v1` prefix.

| Method | Route | Purpose |
| --- | --- | --- |
| `POST` | `/matches` | Create a scheduled match (`201`) |
| `GET` | `/matches` | List/filter matches (`200`) |
| `GET` | `/matches/{match_id}` | Match details (`200`) |
| `GET` | `/matches/{match_id}/score` | Current score/status (`200`) |
| `GET` | `/matches/{match_id}/events` | Match event timeline (`200`) |
| `POST` | `/events` | Publish one event to Kafka (`202`) |
| `POST` | `/events/batch` | Publish a batch of events (`202`, with per-item results) |
| `GET` | `/health` | Service health (`200` when healthy) |
| `GET` | `/stats` | Processing and request counters (`200`) |

Match listings support `status` (`all`, `live`, `scheduled`, `finished`), `limit`, and `offset`. Timeline requests support `after_seq` and `limit`; `SCORE_UPDATE` does not appear in the stored timeline.

### Example: Create a match

```bash
curl -i -X POST http://localhost:8000/api/v1/matches \
  -H 'Content-Type: application/json' \
  -d '{"match_id":2001,"home_team":"Barcelona","away_team":"Real Madrid","start_time":"2026-12-17T20:00:00Z"}'
```

Choose a new positive `match_id` that does not already exist. Newly created matches start `SCHEDULED`, `0-0`, at minute zero.

### Example: Publish a goal

```bash
curl -i -X POST http://localhost:8000/api/v1/events \
  -H 'Content-Type: application/json' \
  -d '{"match_id":2001,"type":"GOAL","score":"1-0","minute":15,"team":"home","player":"Demo Player","event_id":"demo-2001-goal-1"}'
```

The API can allocate a `seq` automatically when omitted, backed by PostgreSQL. You can also send a positive explicit `seq`. A `202 Accepted` response means **Kafka accepted the publish**; it does **not** guarantee the event has already been applied by the consumer. Refresh the score/timeline after processing.

Event types supported: `KICKOFF`, `GOAL`, `YELLOW_CARD`, `RED_CARD`, `HALF_TIME`, `SECOND_HALF`, `FULL_TIME`, and `SCORE_UPDATE`. For goals/cards, use `team` = `home` or `away` and provide `player`. `score` uses the `home-away` format; `minute` is 0–150.

Batch requests use `{ "events": [ ... ] }`, accept up to 5,000 events, and return accepted/rejected counts and validation error details for the first ten rejected entries.

## Development and testing

From the `backend/` directory:

```bash
go build ./...
go test -count=1 ./...
go vet ./...
```

Some integration tests require live PostgreSQL and Redis and will skip when `POSTGRES_TEST_DSN` or `REDIS_TEST_URL` are missing. To exercise them locally, first start the infrastructure and configure these variables in PowerShell (from the repository root):

```powershell
$pgPass = (docker compose exec -T postgres printenv POSTGRES_PASSWORD).Trim()
$env:POSTGRES_TEST_DSN = "postgres://app_user:$([uri]::EscapeDataString($pgPass))@127.0.0.1:5432/livescores?sslmode=disable"
$env:REDIS_TEST_URL = 'redis://127.0.0.1:6379/15'

cd backend
go test -count=3 ./...
go test -p 8 -count=10 ./...
```

**Use only an isolated nonzero Redis database for tests** (the examples use DB 15). PostgreSQL tests create temporary schemas. Don't use your production database for integration tests; don't publish connection strings or passwords.

The project was locally validated with Docker Compose, match events, batch ingestion, automatic sequence allocation, duplicate/stale event handling, and concurrent requests. The event metrics are shared through Redis; `events_received`, `events_applied`, `events_duplicate`, `events_stale`, `events_rejected`, `requests`, `matches`, and derived uptime/rate are available at `/stats`.

## Repository layout

```text
backend/
  cmd/api/                REST API entry point
  cmd/consumer/           Kafka consumer entry point
  internal/cache/         Redis match/timeline storage and recovery
  internal/database/      PostgreSQL queries, sequence allocator, snapshot writer
  internal/handlers/      HTTP handlers and validation
  internal/kafka/         Kafka producer/consumer
  internal/metrics/       Redis-backed counters
  internal/models/        Shared data models
  internal/processor/     Atomic Redis event processor
  internal/server/        HTTP router
database/
  init.sql                Fresh database schema
  migrations/             Existing-database migrations
frontend/                 HTML/CSS/JS UI and mock data
docs/                     Architecture, API contract, workflow, course description
scripts/                  Official testing-script status
nginx.conf                Static frontend and API reverse proxy
docker-compose.yml        Local infrastructure and app services
```

## Known limitations and course notes

- The project is designed for **local demonstration**, not an Internet-exposed production deployment. Admin actions have no authentication/authorization.
- PostgreSQL sequence reservations are durable and prevent reusing sequence numbers, but gaps can occur after failed publishes. Concurrent requests may publish/apply in a different order; sequence uniqueness does not guarantee strict ordering.
- Event metrics are best-effort, not transactional exactly-once counters under retries/crashes.
- The official course testing scripts are not included. See [`scripts/README.md`](scripts/README.md) and do not redistribute restricted course files.
- See [`docs/365-scores-description.md`](docs/365-scores-description.md) for the official project description, [`docs/api-contract.md`](docs/api-contract.md) for routes/semantics, and [`docs/team-workflow.md`](docs/team-workflow.md) for contributor workflow.

## Team workflow

Each contributor works on their assigned issue and branch, tests changes, opens a PR with the requested `name_#issue_number` title and `Closes #N`, and requests review by another team member before merging. Keep credentials and private course materials out of the repository.

## AI assistance

AI tools were used to assist with initial project scaffolding, integration, and documentation. The team reviewed, tested, and validated the final implementation.
