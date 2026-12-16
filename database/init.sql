CREATE TABLE IF NOT EXISTS matches (
    match_id     BIGINT       PRIMARY KEY CHECK (match_id > 0),
    home_team    VARCHAR(80)  NOT NULL,
    away_team    VARCHAR(80)  NOT NULL,
    start_time   TIMESTAMPTZ  NOT NULL,
    score        VARCHAR(9)   NOT NULL DEFAULT '0-0' CHECK (score ~ '^[0-9]+-[0-9]+$'),
    minute       SMALLINT     NOT NULL DEFAULT 0 CHECK (minute BETWEEN 0 AND 150),
    status       VARCHAR(10)  NOT NULL DEFAULT 'SCHEDULED'
                 CHECK (status IN ('SCHEDULED', 'LIVE', 'HALF_TIME', 'FINISHED')),
    last_seq     BIGINT       NOT NULL DEFAULT 0 CHECK (last_seq >= 0),
    status_seq   BIGINT       NOT NULL DEFAULT 0 CHECK (status_seq >= 0),
    yellow_home  SMALLINT     NOT NULL DEFAULT 0 CHECK (yellow_home >= 0),
    red_home     SMALLINT     NOT NULL DEFAULT 0 CHECK (red_home >= 0),
    yellow_away  SMALLINT     NOT NULL DEFAULT 0 CHECK (yellow_away >= 0),
    red_away     SMALLINT     NOT NULL DEFAULT 0 CHECK (red_away >= 0),
    finished_at  TIMESTAMPTZ,
    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_matches_status ON matches (status, match_id);

CREATE TABLE IF NOT EXISTS match_events (
    event_id  VARCHAR(64)  PRIMARY KEY,
    match_id  BIGINT       NOT NULL REFERENCES matches (match_id),
    seq       BIGINT       NOT NULL CHECK (seq > 0),
    type      VARCHAR(16)  NOT NULL CHECK (type IN
              ('KICKOFF', 'GOAL', 'YELLOW_CARD', 'RED_CARD', 'HALF_TIME', 'SECOND_HALF', 'FULL_TIME')),
    minute    SMALLINT     NOT NULL CHECK (minute BETWEEN 0 AND 150),
    team      VARCHAR(4)   CHECK (team IN ('home', 'away')),
    player    VARCHAR(80),
    reason    VARCHAR(24),
    score     VARCHAR(9)   NOT NULL CHECK (score ~ '^[0-9]+-[0-9]+$'),
    ts        TIMESTAMPTZ  NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_match_seq ON match_events (match_id, seq);

-- Durable per-match sequence reservations. Apply to existing databases as a migration.
CREATE TABLE IF NOT EXISTS match_sequence_allocations (
    match_id BIGINT PRIMARY KEY REFERENCES matches(match_id) ON DELETE CASCADE,
    last_allocated BIGINT NOT NULL CHECK (last_allocated > 0)
);
