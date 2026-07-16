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
  <a href="#build--test"><img alt="build" src="https://img.shields.io/badge/build-passing-brightgreen"></a>
  <a href="#build--test"><img alt="tests" src="https://img.shields.io/badge/tests-12%20unit%20%2B%20soak-brightgreen"></a>
  <img alt="go version" src="https://img.shields.io/badge/go-1.22-blue">
  <img alt="license" src="https://img.shields.io/badge/license-MIT-lightgrey">
  <img alt="version" src="https://img.shields.io/badge/version-v0.1.0-orange">
</p>

`telesqs` is a small, dependency-light Go binary that runs as a
[Telegraf `outputs.execd`](https://github.com/influxdata/telegraf/tree/master/plugins/outputs/execd)
external plugin: Telegraf streams newline-delimited JSON metrics to its
stdin, and `telesqs` decodes, routes, aggregates, and reliably publishes
them to Amazon SQS. Stock Telegraf ships no native SQS output — this fills
that gap without forking or rebuilding Telegraf itself.

## Why this exists

Telegraf is great at collecting metrics but has no first-class SQS sink.
The usual workarounds — `outputs.file` + a cron job, or `outputs.http` +
API Gateway — add either latency or infrastructure you don't need. `telesqs`
is a single static binary Telegraf spawns and pipes metrics into directly.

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
                                                             passed through)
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
                                                              ▼
                                                          Amazon SQS
```

- **decode** (`metric.go`) — reads one JSON object per line off stdin,
  matching Telegraf's execd `data_format = "json"` output.
- **route** (`router.go`) — maps a metric's name to a target queue.
- **aggregate** (`aggregator.go`) — health-check metrics are windowed per
  node over a flush interval and merged into one `checks` map per message;
  `node_status` heartbeats are forwarded immediately.
- **envelope** (`envelope.go`) — wraps the payload in the standard
  envelope (`message_id`, `sequence_number`, `idempotency_key`, etc.) and
  gzip+base64-encodes it **only when the marshaled payload exceeds a
  configurable threshold** (default 8KB) — small heartbeats are sent as raw
  JSON, since compressing them would make them larger, not smaller.
- **publish** (`publisher.go`) — sends in batches of up to 10 (SQS's
  `SendMessageBatch` limit), retrying throttled/5xx/network errors with
  exponential backoff and jitter; permanent errors (bad request, auth,
  missing queue) fail fast instead of retrying blindly.

## Non-functional design notes

These constraints came out of an explicit design review before writing
code — see them as the answer to "why does this look the way it does":

- **Latency**: this is not a request/response hot path — Telegraf writes
  metrics on its own collection cadence (seconds, not microseconds), so
  there's no caller blocked on a response. The real risk is *backpressure*:
  if SQS is slow, the adapter must keep draining stdin without unbounded
  memory growth. That's what the soak test (`soak_test.go`) checks, not a
  microbenchmark of decode speed.
- **Compression**: SQS caps messages at 256KB and does no compression of
  its own — but always gzip+base64-wrapping would make the common case (a
  few-hundred-byte heartbeat) *larger*. Compression only kicks in above a
  size threshold.
- **Multiple queues**: `telesqs` is config-driven by queue name
  (`Queue` → queue URL map), so adding a third named queue is a config
  change. The publisher's per-queue sender map is structured so a future
  multi-region/multi-account setup is a drop-in without a redesign — that
  is explicitly *not* built in v0.1, since nothing needs it yet.
- **Reliability**: retry with exponential backoff + jitter on
  transient/throttling errors; partial-batch failures retry only the
  failed entries, not the whole batch. DLQ/retention policy is left to the
  SQS queue configuration itself — `telesqs` doesn't reimplement that.

## Configuration

All configuration is via environment variables:

| Variable                      | Default        | Description                                          |
|--------------------------------|----------------|-------------------------------------------------------|
| `AWS_DEFAULT_REGION`            | `us-east-1`    | AWS region for the SQS client                          |
| `SQS_HEALTH_EVENTS_QUEUE_URL`   | *(required)*   | Queue URL for windowed health-check messages           |
| `SQS_NODE_STATUS_QUEUE_URL`     | *(required)*   | Queue URL for node heartbeat messages                  |
| `FLUSH_INTERVAL_SECONDS`        | `30`           | How often buffered health-check windows are flushed    |
| `COMPRESSION_THRESHOLD_BYTES`   | `8192`         | Payload size above which gzip+base64 kicks in          |
| `LOG_LEVEL`                     | `info`         | `debug`, `info`, or `error`                            |
| `DRY_RUN`                       | `false`        | Print built envelopes to stdout instead of publishing  |

AWS credentials come from the SDK's default credential chain (env vars,
shared config, instance/task role) — `telesqs` does not read or store
credentials itself.

## Telegraf wiring

```toml
[[outputs.execd]]
  command = ["/opt/telesqs/telesqs"]
  restart_delay = "10s"
  data_format = "json"
```

## Build & test

```sh
go build ./...             # compile
go vet ./...                # static checks
go test ./...                # unit tests (fast, run in CI on every change; soak test is skipped)
SOAK=1 go test -run TestSoak -v ./...   # non-functional soak test (~15s, opt-in only)
```

Manual smoke test without any AWS credentials:

```sh
echo '{"name":"node_status","tags":{"node":"dgx-001"},"fields":{"status":"healthy"},"timestamp":1700000000}' \
  | ./telesqs -dry-run
```

## What's in v0.1, what's deferred

**In v0.1**: stdin decode, routing, windowed aggregation, standard
envelope, conditional gzip compression, batched publish with retry +
backoff, config-driven multi-queue support, dry-run mode, unit + soak
test coverage.

**Deferred to v0.2+**: multi-region/multi-account routing, pluggable
non-SQS backends, a self-observability metrics endpoint, on-disk buffering
for extended SQS outages, configurable compression algorithms beyond gzip.

## License

MIT — see [LICENSE](LICENSE).
