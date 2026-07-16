package telesqs

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"io"
	"strings"
	"testing"
)

func TestEnvelopeBuilder_SmallPayloadSentUncompressed(t *testing.T) {
	b := NewEnvelopeBuilder(8 * 1024)
	env, err := b.Build(QueueNodeStatus, map[string]interface{}{"node": "dgx-001", "status": "healthy"})
	if err != nil {
		t.Fatalf("Build error: %v", err)
	}
	if env.Compression != "" {
		t.Fatalf("expected no compression for small payload, got %q", env.Compression)
	}
	if len(env.Payload) == 0 {
		t.Fatalf("expected raw payload to be set")
	}
	if env.PayloadEncoded != "" {
		t.Fatalf("expected payload_encoded to be empty for uncompressed message")
	}
	if env.TTLSeconds != 60 {
		t.Fatalf("expected node-status TTL 60, got %d", env.TTLSeconds)
	}
	if env.MessageVersion != "1.0" || env.Source != "telegraf-agent" {
		t.Fatalf("unexpected envelope metadata: %+v", env)
	}
}

func TestEnvelopeBuilder_LargePayloadCompressed(t *testing.T) {
	b := NewEnvelopeBuilder(64) // tiny threshold forces compression in this test
	big := map[string]interface{}{"node": "dgx-001", "blob": strings.Repeat("x", 1000)}
	env, err := b.Build(QueueHealthEvents, big)
	if err != nil {
		t.Fatalf("Build error: %v", err)
	}
	if env.Compression != "gzip" {
		t.Fatalf("expected gzip compression, got %q", env.Compression)
	}
	if len(env.Payload) != 0 {
		t.Fatalf("expected raw payload to be empty when compressed")
	}
	if env.TTLSeconds != 120 {
		t.Fatalf("expected health-events TTL 120, got %d", env.TTLSeconds)
	}

	decoded, err := base64.StdEncoding.DecodeString(env.PayloadEncoded)
	if err != nil {
		t.Fatalf("base64 decode error: %v", err)
	}
	gz, err := gzip.NewReader(bytes.NewReader(decoded))
	if err != nil {
		t.Fatalf("gzip reader error: %v", err)
	}
	raw, err := io.ReadAll(gz)
	if err != nil {
		t.Fatalf("gzip read error: %v", err)
	}
	var got map[string]interface{}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal decompressed payload: %v", err)
	}
	if got["node"] != "dgx-001" {
		t.Fatalf("round-tripped payload mismatch: %+v", got)
	}
}

func TestEnvelopeBuilder_SequenceNumberMonotonic(t *testing.T) {
	b := NewEnvelopeBuilder(8 * 1024)
	e1, _ := b.Build(QueueNodeStatus, map[string]interface{}{"a": 1})
	e2, _ := b.Build(QueueNodeStatus, map[string]interface{}{"a": 2})
	if e2.SequenceNumber != e1.SequenceNumber+1 {
		t.Fatalf("expected monotonic sequence, got %d then %d", e1.SequenceNumber, e2.SequenceNumber)
	}
	if e1.MessageID == e2.MessageID || e1.IdempotencyKey == e2.IdempotencyKey {
		t.Fatalf("expected unique message_id/idempotency_key per envelope")
	}
}
