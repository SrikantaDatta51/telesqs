# Changelog

## v0.2.0 — 2026-07-16

- YAML config file (`queues.go`: `MatchRule` + `QueueConfig`) replaces environment-variable queue wiring: each queue in `config.yaml` pairs a name/URL with a match condition (metric name, tag equality, field equality, or a numeric field threshold). No queue name is baked into the binary; the same queue may appear in more than one entry so a metric can feed a windowed queue and also escalate to a second queue immediately (see the worked examples in the shipped `config.yaml`).
- Stale/down-node detection: after `stale_node_threshold` (default 3, set in `config.yaml`) consecutive flush windows with no metric for a node, synthesizes one `node_status` DOWN message, and a symmetric UP message the moment the node reports again. These synthetic events are dispatched through the same generic match logic as every other metric, no special-cased routing branch.
- Restructured into a standard `cmd/telesqs` + `internal/telesqs` Go layout.
- `SQS_ENDPOINT_URL` override so the adapter (and its tests) can target a local SQS-compatible emulator instead of real AWS.
- Local ElasticMQ emulator via `docker-compose.yml` + `deploy/elasticmq.conf`, with the queues from the shipped `config.yaml` example pre-declared.
- Integration tests (`internal/telesqs/integration_test.go`, build tag `integration`) exercising the real SQS wire protocol.
- End-to-end test (`test/e2e/e2e_test.go`, build tag `e2e`) that builds and runs the real `cmd/telesqs` binary as a subprocess, driven by a generated `config.yaml`, against a live queue.
- `Makefile` with `build`/`vet`/`test`/`test-integration`/`test-e2e`/`soak`/`docker-up`/`docker-down` targets.
- Log lines longer than 2000 bytes are truncated with a `...[snipped N bytes]` marker instead of flooding stderr.
- README rewritten: table of contents, a quickstart split into build-the-binary / run-locally-via-Docker / deploy-on-Linux-servers, the full AWS credential-resolution chain, a Configuration section with worked YAML examples, and the config-driven routing/escalation/stale-node design rationale.

**Release artifact** (`CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w"`):

| File | MD5 |
| --- | --- |
| `telesqs-v0.2.0-linux-amd64` | `90095c61d552f034514d3510c2ce9268` |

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
