# Changelog

## v0.1.0 — 2026-07-16

Initial release.

- Telegraf `outputs.execd` adapter: decode → route → aggregate → envelope → publish.
- Health-check metrics windowed per node into one `fleet-health-events` message per flush interval; `node_status` heartbeats forwarded immediately.
- Standard message envelope (`message_id`, `message_version`, `sequence_number`, `idempotency_key`, per-queue `ttl_seconds`).
- Conditional gzip+base64 compression above a configurable payload-size threshold (default 8KB).
- Batched SQS publish (up to 10/batch) with exponential backoff + jitter retry on transient errors, partial-batch-failure retry of only the failed entries.
- Config-driven multi-queue support via environment variables.
- `-dry-run` mode for local testing without AWS credentials.
- Unit test coverage (router, aggregator, envelope, publisher) and a non-functional soak test for sustained-load memory stability.
