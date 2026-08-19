# Solution

## 1. What was broken

### Duplicate webhook processing
- `Service.Ingest` used a non-atomic `EventExists -> InsertEvent` flow.
- `events.event_id` had only a non-unique index.
- Concurrent requests with the same `event_id` could both pass the existence check.
- This resulted in duplicate `events` rows and repeated call/stat updates.
- Root cause: deduplication depended on application-level timing instead of a database constraint.

### Recording processing
- Recording processing was started in a background goroutine.
- The goroutine reused the HTTP request context.
- The request context could be cancelled after the handler returned.
- The resulting database update could fail, while the error was discarded.
- The webhook could therefore return `200` even when `recording_processed` was not updated.
- The goroutine was also not tracked by the server, so in-flight recording work could be lost during shutdown/deployment.

### In-memory stats race
- `stats.Cache` is shared across concurrent HTTP handlers.
- `Cache.Get` used the mutex, but `Cache.Record` modified shared state without locking.
- Concurrent webhook processing could therefore lose counter updates and trigger data races.
- Durable PostgreSQL stats could remain correct while `GET /accounts/{id}/stats` returned stale/incorrect in-memory values.

## 2. Idempotency strategy

- PostgreSQL is used as the source of truth for webhook deduplication.
- Added a unique index on `events.event_id`.
- Replaced the separate existence check with:
  `INSERT ... ON CONFLICT (event_id) DO NOTHING`.
- Event insertion, call upsert, and durable account-stat update are performed in a single PostgreSQL transaction.
- `ApplyEvent` reports whether a new event was actually inserted.
- The in-memory stats cache is updated only when a new event is applied.

### Concurrent duplicate behavior

- First request successfully inserts the `event_id` and applies all side effects.
- Concurrent/later requests hit the unique constraint and become no-ops.
- Call statistics are therefore incremented only once.
- Transaction rollback prevents partial durable state if processing fails before commit.
- Same `event_id` with different payloads follows first-write-wins behavior.

### Why PostgreSQL instead of Redis?

- PostgreSQL already stores the durable event/call/statistics state.
- The unique constraint and transaction provide the required atomicity.
- Redis would introduce a second consistency boundary.
- Redis eviction/TTL and Redis/PostgreSQL failure ordering would add additional failure cases.
- Redis was therefore unnecessary for correctness-critical deduplication.

- Existing databases containing duplicate `event_id` values must be cleaned before applying the unique-index migration.
- The migration intentionally fails instead of silently deleting historical data.

## 3. Recording and lifecycle

- Recording processing was changed from detached background work to synchronous processing before acknowledging the webhook.
- Processing failures are logged and returned as non-2xx responses.
- The provider can therefore retry failed recording processing.
- Retries remain safe because event ingestion is idempotent:
  - event/call/stats are not applied again
  - recording processing can be retried
- No untracked recording goroutine remains after a successful response.
- This prevents acknowledged in-flight recording work from being lost during deployment.

### Tradeoff

- Synchronous recording processing increases webhook latency.
- For a production system with heavier recording work, I would use a durable queue with explicitly managed workers and shutdown handling.

## 4. 10,000 webhooks/second

- Keep PostgreSQL as the durable idempotency boundary.
- Run stateless ingestion instances behind a load balancer.
- Move recording processing to a durable queue/stream.
- Horizontally scale recording workers.
- Add backpressure and queue monitoring.
- Tune PostgreSQL connection pools and write throughput.
- Add metrics/tracing around ingestion latency, duplicate rate, failures, and queue depth.
- Evaluate partitioning/sharding only after measuring the actual database bottleneck.
- Redis could be used for non-authoritative caching/coordination, but not as the correctness boundary for deduplication.