package telesqs

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

// envelopeSource identifies this adapter as the producer, per the
// message-envelope contract in fleet-api/docs/sqs-topic-mapping.md (tag
// ALTUS-20280), which enumerates "telegraf-agent" as one of the valid
// source values.
const envelopeSource = "telegraf-agent"

// ttlByQueue mirrors the per-queue TTL documented in sqs-topic-mapping.md:
// fleet-health-events messages are relevant for 120s, fleet-node-status
// heartbeats for 60s. QueueCritical (escalations via REROUTE_RULES, not in
// sqs-topic-mapping.md) gets a short 30s TTL — by the time an escalation is
// that stale, a fresher one has likely already superseded it.
var ttlByQueue = map[Queue]int{
	QueueHealthEvents: 120,
	QueueNodeStatus:   60,
	QueueCritical:     30,
}

// Envelope is the standard message wrapper every queue in
// sqs-topic-mapping.md expects.
type Envelope struct {
	MessageID       string          `json:"message_id"`
	MessageVersion  string          `json:"message_version"`
	Timestamp       string          `json:"timestamp"`
	Source          string          `json:"source"`
	CorrelationID   *string         `json:"correlation_id"`
	IdempotencyKey  string          `json:"idempotency_key"`
	SequenceNumber  uint64          `json:"sequence_number"`
	TTLSeconds      int             `json:"ttl_seconds"`
	Compression     string          `json:"compression,omitempty"`
	Payload         json.RawMessage `json:"payload,omitempty"`
	PayloadEncoded  string          `json:"payload_encoded,omitempty"`
}

// EnvelopeBuilder assigns monotonically increasing sequence numbers per
// adapter process, as required by the envelope contract ("sequence_number
// (monotonic per source)").
type EnvelopeBuilder struct {
	seq                 uint64
	compressionThreshold int
}

func NewEnvelopeBuilder(compressionThresholdBytes int) *EnvelopeBuilder {
	return &EnvelopeBuilder{compressionThreshold: compressionThresholdBytes}
}

// Build marshals payload, wraps it in the standard envelope, and gzips +
// base64-encodes it only when the marshaled payload exceeds
// compressionThreshold. Small payloads (the common case: node_status
// heartbeats, a handful of health checks) are sent as raw JSON, since
// gzip+base64 overhead makes small messages *larger*, not smaller.
func (b *EnvelopeBuilder) Build(queue Queue, payload map[string]interface{}) (Envelope, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return Envelope{}, err
	}

	env := Envelope{
		MessageID:      uuid.NewString(),
		MessageVersion: "1.0",
		Timestamp:      time.Now().UTC().Format(time.RFC3339),
		Source:         envelopeSource,
		CorrelationID:  nil,
		IdempotencyKey: uuid.NewString(),
		SequenceNumber: atomic.AddUint64(&b.seq, 1),
		TTLSeconds:     ttlByQueue[queue],
	}

	if len(raw) > b.compressionThreshold {
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		if _, err := gz.Write(raw); err != nil {
			return Envelope{}, err
		}
		if err := gz.Close(); err != nil {
			return Envelope{}, err
		}
		env.Compression = "gzip"
		env.PayloadEncoded = base64.StdEncoding.EncodeToString(buf.Bytes())
	} else {
		env.Payload = raw
	}

	return env, nil
}
