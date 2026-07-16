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

`telesqs` is a small, dependency-light Go binary that runs as a generic
[Telegraf `outputs.execd`](https://github.com/influxdata/telegraf/tree/master/plugins/outputs/execd)
external plugin: Telegraf streams newline-delimited JSON metrics to its
stdin, and `telesqs` decodes, routes, aggregates, and reliably publishes
them to Amazon SQS. Stock Telegraf ships no native SQS output, so this
fills that gap without forking or rebuilding Telegraf itself. Nothing about
`telesqs` is specific to any one fleet, vendor, or metric set: every queue
and routing condition is defined in a YAML config file, not compiled in.

## Table of contents

- [Why this exists](#why-this-exists)
- [Quickstart](#quickstart)
  - [a) Build the binary (optional)](#a-build-the-binary-optional)
  - [b) Run locally via Docker](#b-run-locally-via-docker)
  - [c) Deploy on Linux servers](#c-deploy-on-linux-servers)
- [Repo layout](#repo-layout)
- [Architecture](#architecture)
- [Configuration](#configuration)
- [Routing, escalation, and node-down detection](#routing-escalation-and-node-down-detection)
- [AWS credentials](#aws-credentials)
- [Telegraf wiring](#telegraf-wiring)
- [Testing](#testing)
- [Non-functional design notes](#non-functional-design-notes)
- [What's in v0.2, what's deferred](#whats-in-v02-whats-deferred)
- [License](#license)

## Why this exists

Telegraf is great at collecting metrics but has no first-class SQS sink.
The usual workarounds, `outputs.file` plus a cron job, or `outputs.http`
plus API Gateway, add either latency or infrastructure you don't need.
`telesqs` is a single static binary Telegraf spawns and pipes metrics into
directly, and it routes those metrics to one or more SQS queues purely
based on a YAML config file you control.

## Quickstart

Requires Go 1.22+ to build from source. Docker is only needed for the
"run locally" and integration/e2e-test paths; a Linux server deployment
needs neither, just the compiled binary.

### a) Build the binary (optional)

Skip this if you're only running the Docker Compose stack below, or if
you're grabbing a prebuilt binary from a release.

```sh
go build -o bin/telesqs ./cmd/telesqs
```

To try it by hand with no AWS account, no credentials, and no config file
at all:

```sh
echo '{"name":"node_status","tags":{"node":"dgx-001"},"fields":{"status":"healthy"},"timestamp":1700000000}' \
  | ./bin/telesqs -dry-run
```

`-dry-run` prints the built envelope to stdout instead of publishing, so it
never needs an SQS queue, AWS credentials, or a queues config.

### b) Run locally via Docker

This spins up a local SQS emulator (ElasticMQ) and runs telesqs's fast unit
tests, real-wire-protocol integration tests, and a true end-to-end run of
the compiled binary talking to that emulator, all with zero AWS account or
cost.

```sh
# 1. Build and run the fast unit test suite (no network, no docker needed)
make build
make test

# 2. Bring up the local SQS emulator, queues from deploy/elasticmq.conf
make docker-up

# 3. Run the real-wire-protocol integration tests, then a full end-to-end
#    run of the compiled binary against that emulator
make test-integration
make test-e2e

# 4. Tear the emulator down when done
make docker-down
```

### c) Deploy on Linux servers

`telesqs` is a single static binary plus one YAML config file; there is no
runtime, package manager, or database dependency to install alongside it.

1. Copy the binary (from step a, or a release download) to the target
   host, e.g. `/opt/telesqs/telesqs`.
2. Copy a `config.yaml` next to it (or anywhere; point `TELESQS_CONFIG` at
   it), see [Configuration](#configuration) for the format.
3. Attach an IAM role or instance profile granting `sqs:SendMessage` and
   `sqs:SendMessageBatch` on the queue ARNs referenced in that config, see
   [AWS credentials](#aws-credentials); no keys or secrets need to live on
   the box.
4. Wire it into Telegraf as an `outputs.execd` plugin, see
   [Telegraf wiring](#telegraf-wiring). Telegraf supervises the process:
   starts it, restarts it on exit, and streams metrics to its stdin.

## Repo layout

```
cmd/telesqs/            main.go, flag parsing, wiring stdin -> pipeline -> SQS
internal/telesqs/        all adapter logic, unexported outside this module
  metric.go               decode newline-delimited JSON off stdin
  queues.go                 MatchRule + QueueConfig: YAML-driven routing conditions
  aggregator.go              windowing, dispatch to matching queues, stale-node detection
  envelope.go                 standard envelope + conditional gzip compression
  publisher.go                  batched SQS publish with retry/backoff
  config.go                      YAML config loading + deployment env vars
  logging.go                      level-gated, length-capped stderr logging
  *_test.go                        unit tests, colocated per file above
  integration_test.go               build-tag `integration`: real SQS wire protocol
  soak_test.go                      opt-in (SOAK=1) sustained-load / leak check
test/e2e/
  e2e_test.go              build-tag `e2e`: builds and runs the real binary
                            as a subprocess against a live queue
config.yaml               worked example config: name-based routing, threshold
                          escalation, and state-based rerouting
deploy/elasticmq.conf     pre-declares the queues config.yaml's example uses
docker-compose.yml        local ElasticMQ emulator for integration/e2e tests
Dockerfile                multi-stage build producing the deployable binary
Makefile                  build/test/test-integration/test-e2e/soak/docker-* targets
```

This is a standard Go `cmd/` + `internal/` layout: `cmd/telesqs` is only
ever the entrypoint (flag parsing and wiring), and everything with actual
behavior lives in `internal/telesqs`, colocated with its tests, and cannot
be imported by any module outside this repo.

## Architecture

```
Telegraf  --(execd stdin, JSON lines)-->  telesqs
                                             │
                              ┌──────────────┼──────────────┐
                              ▼              ▼              ▼
                           decode  -->   dispatch    -->  envelope + compress
                                       (every queue in       (gzip when
                                        config.yaml whose      payload
                                        match condition        exceeds
                                        fires gets a copy;      threshold)
                                        windowed entries              │
                                        merge per node until          ▼
                                        the next flush)         publish (batched,
                                                                  retry + backoff,
                                                                  per queue name)
                                                                        │
                                          ┌─────────────────────────────┼─────────────────────┐
                                          ▼                             ▼                     ▼
                                   <queue A, per                 <queue B, per          <queue N, per
                                    config.yaml>                  config.yaml>           config.yaml>
```

A rendered, visual version of this diagram is linked from the project's
release notes.

- **decode** (`metric.go`) - reads one JSON object per line off stdin,
  matching Telegraf's execd `data_format = "json"` output.
- **dispatch** (`aggregator.go`, using `queues.go`) - every queue defined
  in the config is checked against every incoming metric; each queue whose
  `match` condition fires gets its own copy of that metric. A queue marked
  `window: true` merges every match into one message per node per flush
  interval instead of sending immediately. The same dispatch path handles
  the synthetic `node_status` DOWN/UP events described below, they are not
  a special case.
- **envelope** (`envelope.go`) - wraps the payload in the standard
  envelope (`message_id`, `sequence_number`, `idempotency_key`, etc.) and
  gzip+base64-encodes it only when the marshaled payload exceeds a
  configurable threshold (default 8KB). Small heartbeats are sent as raw
  JSON, since compressing them would make them larger, not smaller.
- **publish** (`publisher.go`) - sends in batches of up to 10 (SQS's
  `SendMessageBatch` limit), retrying throttled/5xx/network errors with
  exponential backoff and jitter; permanent errors (bad request, auth,
  missing queue) fail fast instead of retrying blindly.

## Configuration

Queue definitions live entirely in a YAML file, there is no queue name or
URL baked into the binary. `telesqs` reads the path in `$TELESQS_CONFIG`,
defaulting to `./config.yaml`. See the full worked example at
[`config.yaml`](config.yaml); the shape is:

```yaml
queues:
  - name: <queue-name>       # used as the OutboundMessage's queue key
    url: <sqs-queue-url>     # real SQS queue URL (or an emulator URL for testing)
    window: true|false       # merge matches per node until the next flush (default false)
    ttl_seconds: <int>       # envelope TTL for this route (default 60)
    match:
      metrics: [<name>, ...] # optional; empty means "any metric name"
      tag: <tag-key>         # optional; match tags[tag] == equals
      field: <field-key>     # optional; match fields[field] == equals, or vs. threshold if operator is set
      equals: <value>        # required with tag or field (unless operator is set)
      operator: > >= < <= == != # optional; requires field and threshold
      threshold: <number>    # required with operator

flush_interval_seconds: 30        # default 30
compression_threshold_bytes: 8192 # default 8192
stale_node_threshold: 3           # default 3
```

The same `name`/`url` pair can appear in more than one `queues` entry, each
with its own `match`, so one physical SQS queue can be reached through
several independent conditions.

**Worked example 1, route a specific metric to a specific queue:**

```yaml
queues:
  - name: fleet-health-events
    url: "https://sqs.us-east-1.amazonaws.com/123456789012/fleet-health-events"
    window: true
    match:
      metrics: ["gpu_health", "ib_health"]
```

Every `gpu_health` or `ib_health` metric is merged into one message per
node per flush interval and sent to `fleet-health-events`. No tag or field
condition at all, just "these metric names go to this queue".

**Worked example 2, push a specific state of a metric to another queue
once it crosses a threshold:**

```yaml
queues:
  - name: fleet-health-events
    url: "https://sqs.us-east-1.amazonaws.com/123456789012/fleet-health-events"
    window: true
    match:
      metrics: ["gpu_health"]

  - name: fleet-alerts-critical
    url: "https://sqs.us-east-1.amazonaws.com/123456789012/fleet-alerts-critical"
    match:
      metrics: ["gpu_health"]
      field: "value"
      operator: ">"
      threshold: 90
```

Both entries can match the same incoming `gpu_health` metric: it always
gets folded into the windowed `fleet-health-events` batch, and if its
`value` field is above 90, that single reading is *also* sent immediately
to `fleet-alerts-critical`. This is an escalation, not a reroute, the
metric still goes where it always goes, and an extra copy goes somewhere
else only when its state warrants it. See
[`TestAggregator_ThresholdEscalationFeedsSecondQueue`](internal/telesqs/aggregator_test.go)
for the exact behavior this produces.

Environment variables remain for deployment-environment concerns only,
never for queue definitions:

| Variable               | Default        | Description                                             |
|-------------------------|----------------|-----------------------------------------------------------|
| `TELESQS_CONFIG`         | `config.yaml`  | Path to the YAML config file described above              |
| `AWS_DEFAULT_REGION`      | `us-east-1`    | AWS region for the SQS client                              |
| `SQS_ENDPOINT_URL`         | *(unset)*      | Override the SQS endpoint (local emulator testing only)     |
| `LOG_LEVEL`                 | `info`         | `debug`, `info`, or `error`                                   |
| `DRY_RUN`                     | `false`        | Print built envelopes to stdout instead of publishing          |

A missing config file is only tolerated when `DRY_RUN` is also set (there's
nowhere to publish to anyway); otherwise `telesqs` fails fast at startup
with the parse or validation error, rather than silently running with no
routes. Log lines longer than 2000 bytes (e.g. a metric with an unusually
large tag map) are truncated with a `...[snipped N bytes]` marker rather
than flooding stderr, see `logging.go`.

## Routing, escalation, and node-down detection

`telesqs` is commonly deployed behind **one centralized Telegraf instance**
that fans a set of `inputs.exec` health-check scripts out across an entire
fleet every collection cycle, rather than one Telegraf process per node.
That single fact is what makes stale-node detection meaningful: every
node's data should appear in every window, so a node that stops appearing
entirely (not just failing one check, but vanishing) is a real, actionable
signal.

`telesqs` tracks which flush cycle each node's tag was last seen in. After
`stale_node_threshold` (default 3) consecutive flush windows with no
metric bearing that node's tag, it synthesizes one `node_status` metric:

```json
{"node": "dgx-047", "status": "DOWN", "reason": "no metrics received for 3 consecutive flush windows"}
```

emitted exactly once (not repeated every subsequent flush). This synthetic
metric is dispatched through the exact same `queues.go` matching logic as
any other metric, there is no special-cased "synthetic event" branch, so
whichever `queues` entries match on name `node_status` or on
`field: status, equals: DOWN` will receive it, per your config. The moment
the node reports again, a symmetric recovery metric is emitted the same
way:

```json
{"node": "dgx-047", "status": "UP", "reason": "node resumed reporting metrics after being marked down"}
```

**What this does *not* detect**: a node that's still emitting metrics but
failing a specific check (that's ordinary data flowing through the normal
windowed path, matched like any other metric); or a node down for reasons
that never reach this Telegraf instance in the first place (e.g. the
collecting host itself losing network to that rack, a Telegraf/
infrastructure concern, not something `telesqs` can see or fix).

## AWS credentials

`telesqs` does **not** read, parse, or store AWS credentials itself. It
calls `config.LoadDefaultConfig` from the official AWS SDK for Go v2
(`aws-sdk-go-v2/config`), which resolves credentials through the SDK's
standard chain, checked in this order, first match wins:

1. **Environment variables**, `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`
   (and `AWS_SESSION_TOKEN` for temporary credentials).
2. **Shared config/credentials files**, `~/.aws/credentials` and
   `~/.aws/config` (respecting `AWS_PROFILE` / `AWS_SHARED_CREDENTIALS_FILE`
   if set).
3. **Web identity token**, `AWS_WEB_IDENTITY_TOKEN_FILE` (used by EKS IAM
   roles for service accounts / OIDC federation).
4. **ECS/EKS container credentials**, the container credentials endpoint,
   when running under ECS or on EKS with an attached IAM role.
5. **EC2 instance metadata service (IMDS)**, the instance's attached IAM
   role, when running on an EC2 instance.

For a typical deployment (a process or container on a fleet-management
host), that means: attach an IAM role or instance profile with
`sqs:SendMessage` and `sqs:SendMessageBatch` on the queue ARNs your
`config.yaml` references, and set nothing else, no keys in config files,
no secrets to rotate. `AWS_DEFAULT_REGION` is read separately (not part of
credential resolution) to construct the SQS client's region.

`SQS_ENDPOINT_URL`, if set, overrides the client's endpoint entirely
(pointing at a local emulator like ElasticMQ); it does not affect
credential resolution at all, the SDK still runs its normal chain, which is
why `make test-integration` / `make test-e2e` export dummy static
credentials (`AWS_ACCESS_KEY_ID=test`) so the chain resolves quickly
instead of falling through to a slow IMDS lookup that will never succeed
off-EC2.

If credentials are missing or invalid, `telesqs` does not fail fast at
startup, the SDK resolves credentials lazily, so the first failure surfaces
as a publish error on the first `Flush()`/`Ingest()` call that needs to
send, logged via the normal `[error]` log line.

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
| Unit | `make test` | nothing | Logic bugs in match rules, dispatch, config parsing, and envelope-building against fake senders |
| Integration | `make test-integration` | `make docker-up` | Wire-protocol bugs the fakes can't see (real `SendMessageBatch`/`ReceiveMessage` against ElasticMQ) |
| E2E | `make test-e2e` | `make docker-up` | The compiled binary itself: stdin -> real subprocess (with a real YAML config) -> real queue, end to end |
| Soak | `make soak` | nothing (opt-in, `SOAK=1`) | Memory growth / leaks under sustained fleet-scale load (179 nodes x 2000 cycles) |

`go test ./...` (or `make build && make test`) runs only the unit tests,
integration and e2e files are excluded via Go build tags (`integration`,
`e2e`) specifically so the default fast test loop never needs Docker.

Local end-to-end loop:

```sh
make docker-up          # starts ElasticMQ with config.yaml's example queues pre-declared
make test-integration    # real SQS wire protocol, publish + receive + decode
make test-e2e             # builds cmd/telesqs, writes a temp YAML config, runs the
                           #   binary as a subprocess, feeds it sample metrics on
                           #   stdin, confirms both a node_status and a windowed
                           #   fleet-health-events message land correctly
make docker-down
```

## Non-functional design notes

These constraints came out of an explicit design review before writing
code, see them as the answer to "why does this look the way it does":

- **Latency**: this is not a request/response hot path, Telegraf writes
  metrics on its own collection cadence (seconds, not microseconds), so
  there's no caller blocked on a response. The real risk is *backpressure*:
  if SQS is slow, the adapter must keep draining stdin without unbounded
  memory growth. That's what the soak test checks, not a microbenchmark of
  decode speed.
- **Compression**: SQS caps messages at 256KB and does no compression of
  its own, but always gzip+base64-wrapping would make the common case (a
  few-hundred-byte heartbeat) *larger*. Compression only kicks in above a
  size threshold, verified over the real wire by
  `TestIntegration_CompressionRoundTrip`.
- **Multiple queues**: routing is entirely config-driven (`queues.go`'s
  `MatchRule` + `QueueConfig`, loaded from YAML), so adding a new queue, or
  a new condition that routes to an existing one, is a config change, not
  a code change. The publisher's per-queue-name sender map is structured
  so a future multi-region/multi-account setup is a drop-in without a
  redesign, that is explicitly *not* built in v0.2, since nothing needs it
  yet.
- **Reliability**: retry with exponential backoff and jitter on
  transient/throttling errors; partial-batch failures retry only the
  failed entries, not the whole batch. DLQ/retention policy is left to the
  SQS queue configuration itself, `telesqs` doesn't reimplement that.

## What's in v0.2, what's deferred

**In v0.2** (on top of everything in v0.1): fully YAML-config-driven
routing (`queues.go`'s `MatchRule` + `QueueConfig`, replacing any
hardcoded queue enum) supporting name-based routing, tag-equality routing,
field-equality routing, and numeric-threshold escalation to a second
queue; stale/down-node detection with DOWN/UP synthesis dispatched through
that same generic routing; `cmd/` + `internal/` package layout; SQS
endpoint override for local testing; Docker Compose + ElasticMQ local
emulator; integration tests against a real SQS wire protocol; a true
end-to-end test of the compiled binary; log-line size capping.

**Deferred to v0.3+**: multi-region/multi-account routing, pluggable
non-SQS backends, a self-observability metrics endpoint, on-disk buffering
for extended SQS outages, configurable compression algorithms beyond gzip,
hot-reloading the config file without a process restart.

## License

MIT, see [LICENSE](LICENSE).
