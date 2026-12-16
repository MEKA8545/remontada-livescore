# Remontada LiveScore — Frontend Documentation (Issue #6)

## 1. Frontend Architecture
The frontend is built using **vanilla HTML5, CSS3, and modern ES6+ JavaScript** without external frameworks or build tools, ensuring fast loading and seamless static serving behind Nginx in Docker.

- **`frontend/index.html`**: Semantic single-page structure with accessible landmarks, labeled forms, ARIA live regions, and a keyboard-accessible match details modal.
- **`frontend/css/style.css`**: Dark stadium theme with gold accents, responsive layouts (Desktop, Tablet, Mobile), and `:focus-visible` keyboard indicators.
- **`frontend/js/app.js`**: Application state management, unified `apiFetch` client with `AbortController` timeouts, safe DOM rendering (`document.createElement` + `textContent` to prevent DOM XSS), pagination, and non-overlapping 5-second auto-refresh polling.
- **`frontend/mocks/`**: Static JSON fixtures (`matches.json`, `events.json`, `stats.json`) matching the v1 API contract for independent UI development.

## 2. Implemented Views
1. **Live Matches (`#matchesSection`)**:
   - Displays horizontal match cards with status (`LIVE`, `HALF_TIME`, `SCHEDULED`, `FINISHED`), current match minute, score, and card totals.
   - Status filter buttons (`All`, `Live` including `HALF_TIME`, `Scheduled`, `Finished`) and pagination (`limit=4`).
2. **Match Details & Timeline Modal (`#matchModal`)**:
   - Fetches full match details (`GET /api/v1/matches/{match_id}`) and paginated timeline events (`GET /api/v1/matches/{match_id}/events?after_seq=0&limit=100`, looping if >100 events).
   - Filters out `SCORE_UPDATE` snapshots, orders events ascending by `seq` so late events appear in proper sequence, and displays red card reasons (`STRAIGHT_RED`, `SECOND_YELLOW`).
3. **Admin Control Panel (`#adminSection`)**:
   - **Create Match (`POST /api/v1/matches`)**: Validates positive integer `match_id`, required team names, and sends `start_time` strictly in UTC (`Z`). Handles `201`, `400`, `409`, and `503` responses while preventing duplicate submissions.
   - **Publish Event (`POST /api/v1/events`)**: Supports all 8 event types (`KICKOFF`, `GOAL`, `YELLOW_CARD`, `RED_CARD`, `HALF_TIME`, `SECOND_HALF`, `FULL_TIME`, `SCORE_UPDATE`), required `score` (`home-away`), `minute` (0–150), optional `seq`, conditional `team`/`player` validation, `RED_CARD` reason selector, and idempotent `event_id` preservation across retries. Distinguishes `HTTP 202 Accepted` (queued to Kafka) from consumer persistence.
4. **System Analytics & Health (`#analyticsSection`)**:
   - Queries `GET /api/v1/health` and `GET /api/v1/stats` to display `events_received`, `events_applied`, `events_duplicate`, `events_stale`, `events_rejected`, `events_per_sec`, `requests`, `matches`, and `uptime_sec` without fabricating missing values as zeros.

## 3. API Integration & Mock Mode
- **Default API Base URL**: `/api/v1` (relative same-origin path compatible with Nginx reverse proxy in Docker Compose).
- **Configurable Dev URL**: Click the `API URL` button in the header to point to a standalone local backend (e.g., `http://localhost:8000/api/v1`) stored in `localStorage`.
- **Mock Mode Toggle**: Click `MODE: MOCK DATA` / `MODE: REAL API` in the header to switch between local JSON fixtures and live backend endpoints. Failed real requests display explicit HTTP status, error code, and message rather than silently falling back to mock data.

## 4. Local Development & Docker Deployment
- **Local Development**: Serve `frontend/` using any static server (e.g., VS Code Live Server or `npx serve frontend`).
- **Docker Deployment**: In `docker-compose.yml` / `nginx.conf`, static assets from `frontend/` are served at `/` while `/api/v1/*` requests are reverse-proxied to the Go API container on the same origin.

## 5. Browser Testing & Verification Results
Tested locally in Chromium-based browser against mock fixtures and simulated error/edge cases:
- [x] **Mock Mode Navigation**: Switching across Matches, Admin, and Analytics tabs works without page reloads.
- [x] **Filtering & Pagination**: Status filters (`All`, `Live`, `Scheduled`, `Finished`) reset pagination to page 1; creating additional mock matches dynamically generates multi-page controls.
- [x] **Match Details & Timeline**: Modal loads scoreboard, card breakdown, and `seq`-ordered events while excluding `SCORE_UPDATE`. Closes via `Escape` key, close button, or backdrop click and restores keyboard focus.
- [x] **Admin Forms & Validation**: Rejects invalid IDs, missing teams/players on goals/cards, and out-of-range minutes; preserves `event_id` on identical retries; handles simulated `409` duplicate match IDs.
- [x] **XSS Safety**: Team/player strings containing HTML characters (e.g., `<script>alert(1)</script>`) render strictly as escaped text nodes.
- [x] **Responsive Layout**: Verified layout adaptation at desktop (`1280px`), tablet (`768px`), and mobile (`375px`) viewports.
- [ ] **Full End-to-End Backend Integration**: Pending live deployment with Go API + Kafka + Redis + PostgreSQL stack (`HTTP 201`, `202`, `404`, `422`, `503`, and >50 matches / >100 timeline events against live DB).

## 6. AI Assistance Disclosure
In accordance with course policy, AI assistance was used to review API contract compliance, identify security/accessibility improvements (DOM XSS prevention, ARIA attributes, `AbortController` request handling), and refine frontend code structure. All code was reviewed, tested, and verified by the author.