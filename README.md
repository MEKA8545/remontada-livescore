# Remontada LiveScore
Real-time football score system — FCIS IoT course project.

**Status:** AI-assisted shared starter, not a completed service. Review the starter together before development. The five feature modules are student-owned. The API starts but returns HTTP 501 on unimplemented routes; no real data is processed yet.

## Stack
Go standard library (net/http), Apache Kafka, Redis, PostgreSQL, Docker Compose, HTML/CSS/JavaScript. Proposed clients: franz-go, go-redis/v9, pgx/v5. No frontend framework.

## Quick start
Install Go 1.22 or newer (use the same version across the team) and Git.
```sh
git clone https://github.com/MEKA8545/remontada-livescore.git
cd remontada-livescore/backend
go test ./...
go build ./...
go run ./cmd/api
```
In another terminal: `curl -i http://localhost:8000/api/v1/health` (501 until the infrastructure owner implements the real health check).
For the static frontend starter, from repository root run `python -m http.server 8080 --directory frontend` and visit http://localhost:8080. It is a placeholder, not the required final GUI.

Copy .env.example to .env for future Compose use; the Go starter reads exported environment variables, not .env automatically. Kafka/Redis/PostgreSQL/Compose are assigned work, not yet runnable here.

## Start here
- [Official project description](docs/365-scores-description.md)
- [Architecture and file ownership](docs/architecture.md)
- [API contract checklist](docs/api-contract.md)
- [Team workflow](docs/team-workflow.md)
- [Official testing scripts status](scripts/README.md)
- [Issues](https://github.com/MEKA8545/remontada-livescore/issues)

The official project description is the source of truth. The API contract checklist is a project-specific implementation aid. Keep official testing scripts private until redistribution is permitted.

## Delivery
All five team members implement, test and review real changes. Use one issue per module initially, assigned before work; split into smaller tracked tasks as needed to satisfy course rules. PR titles: `name_#issue_number`. No artificial commits. Integrate a single-match end-to-end flow early; do not wait until final week.
