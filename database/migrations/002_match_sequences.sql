-- Durable per-match sequence reservations. Apply to existing databases as a migration.
CREATE TABLE IF NOT EXISTS match_sequence_allocations (
    match_id BIGINT PRIMARY KEY REFERENCES matches(match_id) ON DELETE CASCADE,
    last_allocated BIGINT NOT NULL CHECK (last_allocated > 0)
);
