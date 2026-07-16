<div align="center"><pre>
  ████████╗███████╗██╗     ███████╗███████╗ ██████╗ ███████╗
  ╚══██╔══╝██╔════╝██║     ██╔════╝██╔════╝██╔═══██╗██╔════╝
     ██║   █████╗  ██║     █████╗  ███████╗██║   ██║███████╗
     ██║   ██╔══╝  ██║     ██╔══╝  ╚════██║██║▄▄ ██║╚════██║
     ██║   ███████╗███████╗███████╗███████║╚██████╔╝███████║
     ╚═╝   ╚══════╝╚══════╝╚══════╝╚══════╝ ╚══▀▀═╝ ╚══════╝
        Reliable metric delivery from Telegraf to Amazon SQS
</pre></div>

<p align="center">
  <a href="#testing"><img alt="build" src="https://img.shields.io/badge/build-passing-brightgreen"></a>
  <a href="#testing"><img alt="tests" src="https://img.shields.io/badge/tests-unit%20%2B%20integration%20%2B%20e2e%20%2B%20soak-brightgreen"></a>
  <img alt="go version" src="https://img.shields.io/badge/go-1.22-blue">
  <img alt="license" src="https://img.shields.io/badge/license-MIT-lightgrey">
  <img alt="version" src="https://img.shields.io/badge/version-v0.2.0-orange">
</p>

`telesqs` is a small, dependency-light Go binary that runs as a
[Telegraf `outputs.execd`](https://github.com/influxdata/telegraf/tree/master/plugins/outputs/execd)
external plugin: Telegraf streams newline-delimited JSON metrics to its
stdin, and `telesqs` decodes, routes, aggregates, and reliably publishes
them to Amazon SQS. Stock Telegraf ships no native SQS output — this fills
that gap without forking or rebuilding Telegraf itself.

## Table of contents

- [Why this exists](#why-this-exists)
- [Quickstart](#quickstart)
- [Repo layout](#repo-layout)
- [Architecture](#architecture)
- [Routing, escalation, and node-down detection](#routing-escalation-and-node-down-detection)
- [AWS credentials](#aws-credentials)
- [Configuration](#configuration)
- [Telegraf wiring](#telegraf-wiring)
- [Testing](#testing)
- [Non-functional design notes](#non-functional-design-notes)
- [What's in v0.2, what's deferred](#whats-in-v02-what-s-deferred)
- [License](#license)

## Why this exists

Telegraf is great at collecting metrics but has no first-class SQS sink.
The usual workarounds — `outputs.file` + a cron job, or `outputs.http` +
API Gateway — add either latency or infrastructure you don't need. `telesqs`
is a single static binary Telegraf spawns and pipes metrics into directly.

## Quickstart

Requires Go 1.22+ and (for integration/e2e tests only) Docker.

```sh
# 1. Build and run the fast unit test suite (no network, no docker needed)
make build
make test

# 2. Bring up a local SQS emulator (ElasticMQ) to test against something real
make docker-up

# 3. Run the real-wire-protocol integration tests, and a full end-to-end
#    run of the compiled binary talking to that emulator
make test-integration
make test-e2e

# 4. Tear the emulator down when done
make docker-down
```

To try the binary by hand without any AWS account or credentials at all:

```sh
go build -o bin/telesqs ./cmd/telesqs
echo '{"name":"node_status","tags":{"node":"dgx-001"},"fields":{"status":"healthy"},"timestamp":1700000000}' \
  | ./bin/telesqs -dry-run
```

`-dry-run` prints the built envelope to stdout instead of publishing, so it
never needs an SQS queue or AWS credentials.

## Repo layout

```
cmd/telesqs/            main.go — flag parsing, wiring stdin -> pipeline -> SQS
internal/telesqs/        all adapter logic, unexported outside this module
  metric.go               decode newline-delimited JSON off stdin
  router.go                map a metric name to a target Queue
  rules.go                  tag/field-value reroute rule parsing + matching
  aggregator.go              windowing, reroute escalation, stale-node detection
  envelope.go                 standard envelope + conditional gzip compression
  publisher.go                  batched SQS publish with retry/backoff
  config.go                      environment-variable configuration
  logging.go                      level-gated, length-capped stderr logging
  *_test.go                        unit tests, colocated per file above
  integration_test.go               build-tag `integration`: real SQS wire protocol
  soak_test.go                       opt-in (SOAK=1) sustained-load / leak check
test/e2e/
  e2e_test.go              build-tag `e2e`: builds and runs the real binary
                            as a subprocess against a live queue
deploy/elasticmq.conf     pre-declares the three queues for local testing
docker-compose.yml        local ElasticMQ emulator for integration/e2e tests
Dockerfile                multi-stage build producing the deployable binary
Makefile                  build/test/test-integration/test-e2e/soak/docker-* targets
```

This is a standard Go `cmd/` + `internal/` layout: `cmd/telesqs` is only
ever the entrypoint (flag parsing and wiring), and everything with actual
behavior lives in `internal/telesqs` where it's colocated with its tests
and cannot be imported by any module outside this repo.

## Architecture

```
Telegraf  --(execd stdin, JSON lines)-->  telesqs
                                             │
                              ┌──────────────┼──────────────┐
                              ▼              ▼              ▼
                           decode  -->    route     -->  aggregate
                                          (by metric name)  (health checks
                                                             windowed per
                                                             node; node_status
                                                             passed through;
                                                             reroute rules +
                                                             stale-node check)
                                                              │
                                                              ▼
                                                     envelope + compress
                                                      (gzip when >8KB)
                                                              │
                                                              ▼
                                                    publish (batched,
                                                     retry + backoff,
                                                     one queue per
                                                     message type)
                                                              │
                                          ┌───────────────────┼───────────────────┐
                                          ▼                   ▼                   ▼
                              fleet-health-events    fleet-node-status   fleet-alerts-critical
                                 (windowed checks)     (heartbeats, DOWN/UP)   (reroute escalations)
```

A rendered, visual version of this diagram (with the reroute/stale-node
data paths called out) is linked from the project's release notes.

- **decode** (`metric.go`) — reads one JSON object per line off stdin,
  matching Telegraf's execd `data_format = "json"` output.
- **route** (`router.go`) — maps a metric's name to a target queue.
- **aggregate** (`aggregator.go`) — health-check metrics are windowed per
  node over a flush interval and merged into one `checks` map per message;
  `node_status` heartbeats are forwarded immediately. Also owns reroute
  escalation and stale-node detection — see the next section.
- **envelope** (`envelope.go`) — wraps the payload in the standard
  envelope (`message_id`, `sequence_number`, `idempotency_key`, etc.) and
  gzip+base64-encodes it **only when the marshaled payload exceeds a
  configurable threshold** (default 8KB) — small heartbeats are sent as raw
  JSON, since compressing them would make them larger, not smaller.
- **publish** (`publisher.go`) — sends in batches of up to 10 (SQS's
  `SendMessageBatch` limit), retrying throttled/5xx/network errors with
  exponential backoff and jitter; permanent errors (bad request, auth,
  missing queue) fail fast instead of retrying blindly.

## Routing, escalation, and node-down detection

`telesqs` sits behind **one centralized Telegraf instance running on the
BCM head node** (`role = "bcm-head-node"` in `telegraf.conf`), which fans
six `inputs.exec` health-check scripts out across the *entire fleet* every
collection cycle — this is not one Telegraf per compute node. That single
fact is what makes both features below possible:

**1. Tag/field-value reroute rules (`REROUTE_RULES`)**

Name-based routing (`router.go`) decides *which queue a metric type goes
to*. Reroute rules are a second, independent layer on top of that: they
match on a **specific tag or field value** and send an *additional*
escalation message to another queue, without changing where the original
metric goes. For example, a `gpu_health` metric normally lands in
`fleet-health-events` as part of its node's windowed batch — but if it
carries `status=FAIL`, you may also want a fast, standalone signal in a
critical-alerts queue immediately, not just folded into the next windowed
flush.

Format: `REROUTE_RULES=metric:key=value:target[;metric:key=value:target...]`

```sh
REROUTE_RULES="gpu_health:status=FAIL:critical;*:status=DOWN:critical"
```

- `metric` — a metric name, or `*` to match any metric.
- `key=value` — checked against the metric's tags first, then its fields.
- `target` — only `critical` is supported in this version, which routes to
  `SQS_CRITICAL_ALERTS_QUEUE_URL`.

If a rule targets `critical` but `SQS_CRITICAL_ALERTS_QUEUE_URL` isn't set,
that rule is dropped at startup (logged once) rather than silently building
messages with nowhere to go.

**2. Stale/down-node detection**

Because one Telegraf instance sees the *whole fleet* every cycle, a node
that stops appearing in the metric stream entirely — not just failing one
check, but vanishing — is a real, actionable signal, not a coincidence of
per-node scheduling. `telesqs` tracks which flush cycle each node's tag was
last seen in. After `STALE_NODE_THRESHOLD` (default 3) consecutive flush
windows with no metric bearing that node's tag, it synthesizes one
`fleet-node-status` message:

```json
{"node": "dgx-047", "status": "DOWN", "reason": "no metrics received for 3 consecutive flush windows"}
```

emitted exactly once (not repeated every subsequent flush), and — if a
`REROUTE_RULES` entry matches `status=DOWN` — also escalated to the
critical queue, reusing the same reroute engine. The moment the node
reports again, a symmetric recovery message is emitted:

```json
{"node": "dgx-047", "status": "UP", "reason": "node resumed reporting metrics after being marked down"}
```

**What this does *not* detect**: a node that's still emitting metrics but
failing a specific check (that's ordinary `status=FAIL` data flowing
through the normal windowed path); or a node down for reasons that never
reach this Telegraf instance in the first place (e.g. the head node itself
losing network to that rack — a single-point-of-failure that's a Telegraf/
infrastructure concern, not something `telesqs` can see or fix).

## AWS credentials

`telesqs` does **not** read, parse, or store AWS credentials itself. It
calls `config.LoadDefaultConfig` from the official AWS SDK for Go v2
(`aws-sdk-go-v2/config`), which resolves credentials through the SDK's
standard chain, checked in this order, first match wins:

1. **Environment variables** — `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`
   (/ `AWS_SESSION_TOKEN` for temporary credentials).
2. **Shared config/credentials files** — `~/.aws/credentials` and
   `~/.aws/config` (respecting `AWS_PROFILE` / `AWS_SHARED_CREDENTIALS_FILE`
   if set).
3. **Web identity token** — `AWS_WEB_IDENTITY_TOKEN_FILE` (used by EKS IAM
   roles for service accounts / OIDC federation).
4. **ECS/EKS container credentials** — the container credentials endpoint,
   when running under ECS or on EKS with an attached IAM role.
5. **EC2 instance metadata service (IMDS)** — the instance's attached IAM
   role, when running on an EC2 instance.

For this adapter's actual deployment target (a process on the BCM head
node, or a container on it), that means: attach an IAM role/instance
profile with `sqs:SendMessage` + `sqs:SendMessageBatch` on the three queue
ARNs, and set nothing else — no keys in config files, no secrets to
rotate. `AWS_DEFAULT_REGION` is read separately (not part of credential
resolution) to construct the SQS client's region.

`SQS_ENDPOINT_URL`, if set, overrides the client's endpoint entirely
(pointing at a local emulator like ElasticMQ) — it does not affect
credential resolution at all; the SDK still runs its normal chain, which is
why `make test-integration` / `make test-e2e` export dummy static
credentials (`AWS_ACCESS_KEY_ID=test`) so the chain resolves quickly
instead of falling through to a slow IMDS lookup that will never succeed
off-EC2.

If credentials are missing or invalid, `telesqs` does not fail fast at
startup — the SDK resolves credentials lazily, so the first failure
surfaces as a publish error on the first `Flush()`/`Ingest()` call that
needs to send, logged via the normal `[error]` log line.

## Configuration

All configuration is via environment variables:

| Variable                        | Default        | Description                                            |
|----------------------------------|----------------|----------------------------------------------------------|
| `AWS_DEFAULT_REGION`              | `us-east-1`    | AWS region for the SQS client                            |
| `SQS_ENDPOINT_URL`                | *(unset)*      | Override the SQS endpoint (local emulator testing only)  |
| `SQS_HEALTH_EVENTS_QUEUE_URL`     | *(required)*   | Queue URL for windowed health-check messages             |
| `SQS_NODE_STATUS_QUEUE_URL`       | *(required)*   | Queue URL for node heartbeat / DOWN-UP messages          |
| `SQS_CRITICAL_ALERTS_QUEUE_URL`   | *(optional)*   | Queue URL for reroute-escalated messages                 |
| `REROUTE_RULES`                   | *(unset)*      | `metric:key=value:target;...` escalation rules           |
| `STALE_NODE_THRESHOLD`            | `3`            | Consecutive missed flushes before a node is marked DOWN  |
| `FLUSH_INTERVAL_SECONDS`          | `30`           | How often buffered health-check windows are flushed      |
| `COMPRESSION_THRESHOLD_BYTES`     | `8192`         | Payload size above which gzip+base64 kicks in            |
| `LOG_LEVEL`                       | `info`         | `debug`, `info`, or `error`                              |
| `DRY_RUN`                         | `false`        | Print built envelopes to stdout instead of publishing    |

Log lines longer than 2000 bytes (e.g. a metric with an unusually large tag
map) are truncated with a `...[snipped N bytes]` marker rather than
flooding stderr — see `logging.go`.

## Telegraf wiring

```toml
[[outputs.execd]]
  command = ["/opt/telesqs/telesqs"]
  restart_delay = "10s"
  data_format = "json"
```

## Testing

Four layers, matching what each is actually able to catch:

| Layer | Command | Needs | Catches |
|---|---|---|---|
| Unit | `make test` | nothing | Logic bugs in routing/aggregation/envelope-building against fake senders |
| Integration | `make test-integration` | `make docker-up` | Wire-protocol bugs the fakes can't see (real `SendMessageBatch`/`ReceiveMessage` against ElasticMQ) |
| E2E | `make test-e2e` | `make docker-up` | The compiled binary itself: stdin -> real subprocess -> real queue, end to end |
| Soak | `make soak` | nothing (opt-in, `SOAK=1`) | Memory growth / leaks under sustained fleet-scale load (179 nodes × 2000 cycles) |

`go test ./...` (or `make build && make test`) runs only the unit tests —
integration and e2e files are excluded via Go build tags (`integration`,
`e2e`) specifically so the default fast test loop never needs Docker.

Local end-to-end loop:

```sh
make docker-up          # starts ElasticMQ with the 3 queues pre-declared
make test-integration    # real SQS wire protocol, publish + receive + decode
make test-e2e             # builds cmd/telesqs, runs it as a subprocess,
                           #   feeds it sample metrics on stdin, confirms
                           #   both a node_status and a windowed
                           #   fleet-health-events message land correctly
make docker-down
```

## Non-functional design notes

These constraints came out of an explicit design review before writing
code — see them as the answer to "why does this look the way it does":

- **Latency**: this is not a request/response hot path — Telegraf writes
  metrics on its own collection cadence (seconds, not microseconds), so
  there's no caller blocked on a response. The real risk is *backpressure*:
  if SQS is slow, the adapter must keep draining stdin without unbounded
  memory growth. That's what the soak test checks, not a microbenchmark of
  decode speed.
- **Compression**: SQS caps messages at 256KB and does no compression of
  its own — but always gzip+base64-wrapping would make the common case (a
  few-hundred-byte heartbeat) *larger*. Compression only kicks in above a
  size threshold, verified over the real wire by
  `TestIntegration_CompressionRoundTrip`.
- **Multiple queues**: `telesqs` is config-driven by queue name
  (`Queue` → queue URL map), so adding a third named queue (as
  `QueueCritical` was) is a config change, not a code change. The
  publisher's per-queue sender map is structured so a future
  multi-region/multi-account setup is a drop-in without a redesign — that
  is explicitly *not* built in v0.2, since nothing needs it yet.
- **Reliability**: retry with exponential backoff + jitter on
  transient/throttling errors; partial-batch failures retry only the
  failed entries, not the whole batch. DLQ/retention policy is left to the
  SQS queue configuration itself — `telesqs` doesn't reimplement that.

## What's in v0.2, what's deferred

**In v0.2** (on top of everything in v0.1): tag/field-value reroute
escalation rules, stale/down-node detection with DOWN/UP synthesis,
`cmd/` + `internal/` package layout, SQS endpoint override for local
testing, Docker Compose + ElasticMQ local emulator, integration tests
against a real SQS wire protocol, a true end-to-end test of the compiled
binary, log-line size capping.

**Deferred to v0.3+**: multi-region/multi-account routing, pluggable
non-SQS backends, a self-observability metrics endpoint, on-disk buffering
for extended SQS outages, configurable compression algorithms beyond gzip,
reroute targets beyond `critical`.

## License

MIT — see [LICENSE](LICENSE).
