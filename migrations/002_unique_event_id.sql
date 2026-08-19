CREATE UNIQUE INDEX idx_events_event_id_unique ON events (event_id);

DROP INDEX IF EXISTS idx_events_event_id;