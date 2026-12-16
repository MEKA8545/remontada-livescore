# Database schema (Module D)

`init.sql` is the PostgreSQL version of the course schema. Differences from the handout:

- `ENUM` and `DATETIME` (MySQL) became `VARCHAR` + `CHECK` and `TIMESTAMPTZ`.
- `ON UPDATE CURRENT_TIMESTAMP` does not exist; the snapshot update sets `updated_at`.
- Added `status_seq` (status has its own ordering) and `finished_at` (Redis TTL after recovery).

## Run

```sh
cp .env.example .env          # then change POSTGRES_PASSWORD
docker compose up -d
docker compose ps
docker compose exec postgres psql -U app_user -d livescores -c '\dt'
```

| Service | From your computer | From containers |
| --- | --- | --- |
| PostgreSQL | localhost:5432 | postgres:5432 |
| Redis | localhost:6379 | redis:6379 |
| Kafka | localhost:9092 | kafka:9092 |

API and web page: `docker compose --profile app up -d --build`, then
http://localhost:8000/api/v1/health and http://localhost:8080.

`init.sql` runs only when the volume is empty. After changing it, `docker compose down -v`
(this **deletes all local data**) and start again.

## Tests

```sh
POSTGRES_TEST_DSN='postgres://app_user:YOUR_PASSWORD@localhost:5432/livescores?sslmode=disable' \
  go test -v ./internal/database ./internal/handlers      # run inside backend/
```

Each test creates its own temporary schema and drops it afterwards.
