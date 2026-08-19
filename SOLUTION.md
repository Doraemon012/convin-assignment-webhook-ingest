# Solution

## What was broken

There were three separate issues in the ingestion path.

First, duplicate webhooks were not handled safely. The code checked whether an
`event_id` already existed and then inserted the event in a separate operation.
Since `event_id` was not unique in the database, two requests arriving at the
same time could both pass the check and insert the same event. That also caused
the call and account statistics to be updated more than once.

Second, recording processing was started in a background goroutine using the
HTTP request context. Once the request finished, that context could be
cancelled, causing the recording update to fail. The error was ignored, so the
webhook could still return success even though the recording was not marked
processed. The goroutine was also not tracked by the server, so in-flight
recording work could be lost during a deployment.

Finally, the in-memory stats cache was shared by all HTTP handlers, but
`Record` did not lock its writes. Concurrent webhooks could therefore lose
increments and trigger data races.

## Idempotency

I used PostgreSQL for deduplication rather than Redis because PostgreSQL already
stores the event and the other durable state involved in processing it.

A unique index was added on `events.event_id`. Ingestion now attempts the event
insert with `ON CONFLICT DO NOTHING`, and the event insert, call update, and
durable account-stat update happen in the same transaction.

This makes the database decide which concurrent delivery wins instead of
depending on a separate existence check. If the event is inserted, the call
and stats are applied. If the event already exists, the request is treated as
a duplicate and those effects are not applied again.

The in-memory stats cache is updated only when a new event was actually
applied.

I considered using Redis for deduplication, but that would make correctness
depend on two separate systems. It would also introduce additional failure
cases around Redis eviction or a Redis/PostgreSQL mismatch. Since the event is
already stored in PostgreSQL, keeping the idempotency check there was simpler.

For an existing database, duplicate `event_id` rows would need to be cleaned
up before applying the unique-index migration. The migration intentionally
fails instead of deleting existing data automatically.

## Recording and lifecycle

Recording processing is now completed before returning a successful response.
If processing fails, the error is logged and the webhook returns a non-2xx
response so the provider can retry it.

A retry is safe because the event is already idempotent: the retry does not
increment the call statistics again, but it can retry the recording update.

This also removes the deployment problem because there is no longer an
untracked recording goroutine that can disappear when the process stops.

The tradeoff is that webhook latency is now slightly higher because the
recording work is synchronous. In a production system with heavier recording
work, I would move this to a durable queue with workers and make the worker
lifecycle explicit.

## At 10,000 webhooks/second

I would keep the database as the durable idempotency boundary, but move
non-critical work such as recording processing to a durable queue. The
ingestion service could then remain stateless and scale horizontally behind a
load balancer, with separate workers consuming the queue.

I would also look at database connection-pool sizing, write throughput,
backpressure, and metrics before deciding whether partitioning or sharding was
necessary. Redis could still be useful for caching or other non-authoritative
work, but I would not use it as the source of truth for event deduplication.