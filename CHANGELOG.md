# Changelog

## v0.2.0 — 2026-07-16

- Tag/field-value reroute rules (`REROUTE_RULES`): match a specific metric's tag or field value and send an additional escalation message to `fleet-alerts-critical`, without changing the metric's normal routing. Rules targeting the critical queue are dropped at startup (logged once) if that queue isn't configured.
- Stale/down-node detection: after `STALE_NODE_THRESHOLD` (default 3) consecutive flush windows with no metric for a node, synthesizes one `fleet-node-status` DOWN message (escalatable via the same reroute rules), and a symmetric UP message the moment the node reports again.
- Restructured into a standard `cmd/telesqs` + `internal/telesqs` Go layout.
- `SQS_ENDPOINT_URL` override so the adapter (and its tests) can target a local SQS-compatible emulator instead of real AWS.
- Local ElasticMQ emulator via `docker-compose.yml` + `deploy/elasticmq.conf`, with the three queues pre-declared.
- Integration tests (`internal/telesqs/integration_test.go`, build tag `integration`) exercising the real SQS wire protocol.
- End-to-end test (`test/e2e/e2e_test.go`, build tag `e2e`) that builds and runs the real `cmd/telesqs` binary as a subprocess against a live queue.
- `Makefile` with `build`/`vet`/`test`/`test-integration`/`test-e2e`/`soak`/`docker-up`/`docker-down` targets.
- Log lines longer than 2000 bytes are truncated with a `...[snipped N bytes]` marker instead of flooding stderr.
- README rewritten with a table of contents, a quickstart, the full AWS credential-resolution chain, and the reroute/stale-node design rationale.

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
