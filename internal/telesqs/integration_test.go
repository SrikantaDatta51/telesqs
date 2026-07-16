//go:build integration

package telesqs

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// Integration tests exercise the real SQS wire protocol (SendMessageBatch,
// ReceiveMessage) against a local ElasticMQ instance instead of a fake
// sqsSender, catching request-shape/serialization bugs the unit tests can't.
// They need `docker compose up -d` running first (see Makefile's
// test-integration target) and are excluded from `go test ./...` by the
// integration build tag.

func integrationEndpoint() string {
	if v := os.Getenv("SQS_ENDPOINT_URL"); v != "" {
		return v
	}
	return "http://localhost:9324"
}

// ElasticMQ assigns every queue this fixed dummy account id regardless of
// configured credentials.
func integrationQueueURL(name string) string {
	return integrationEndpoint() + "/100010001000/" + name
}

func TestIntegration_PublishAndReceive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	client, err := NewSQSClient(ctx, "us-east-1", integrationEndpoint())
	if err != nil {
		t.Fatalf("NewSQSClient: %v", err)
	}

	queueURL := integrationQueueURL("fleet-health-events")
	pub := NewPublisher(client, map[Queue]string{QueueHealthEvents: queueURL})
	envBuilder := NewEnvelopeBuilder(8 * 1024)

	payload := map[string]interface{}{
		"node":    "dgx-integration-test",
		"az":      "az1",
		"cluster": "test-cluster",
		"checks": map[string]interface{}{
			"gpu_health": map[string]interface{}{"status": "OK"},
		},
	}
	env, err := envBuilder.Build(QueueHealthEvents, payload)
	if err != nil {
		t.Fatalf("Build envelope: %v", err)
	}

	if err := pub.PublishBatch(ctx, QueueHealthEvents, []Envelope{env}); err != nil {
		t.Fatalf("PublishBatch: %v", err)
	}

	out, err := client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:            aws.String(queueURL),
		MaxNumberOfMessages: 1,
		WaitTimeSeconds:     5,
	})
	if err != nil {
		t.Fatalf("ReceiveMessage: %v", err)
	}
	if len(out.Messages) != 1 {
		t.Fatalf("expected 1 message on fleet-health-events, got %d", len(out.Messages))
	}

	var got Envelope
	if err := json.Unmarshal([]byte(*out.Messages[0].Body), &got); err != nil {
		t.Fatalf("unmarshal received body: %v", err)
	}
	if got.MessageID != env.MessageID {
		t.Fatalf("message_id mismatch: got %s want %s", got.MessageID, env.MessageID)
	}
	if got.Source != envelopeSource {
		t.Fatalf("source mismatch: got %s want %s", got.Source, envelopeSource)
	}

	_, _ = client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(queueURL),
		ReceiptHandle: out.Messages[0].ReceiptHandle,
	})
}

// TestIntegration_CompressionRoundTrip confirms a payload above the
// compression threshold is delivered gzip+base64 encoded and is decodable on
// the receiving end, over the real wire (not just in-memory, per
// envelope_test.go's unit coverage).
func TestIntegration_CompressionRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	client, err := NewSQSClient(ctx, "us-east-1", integrationEndpoint())
	if err != nil {
		t.Fatalf("NewSQSClient: %v", err)
	}

	queueURL := integrationQueueURL("fleet-node-status")
	pub := NewPublisher(client, map[Queue]string{QueueNodeStatus: queueURL})
	envBuilder := NewEnvelopeBuilder(16) // force compression on almost anything

	payload := map[string]interface{}{
		"node":   "dgx-integration-compression",
		"status": "UP",
		"detail": "a payload large enough to exceed the tiny 16-byte threshold set above",
	}
	env, err := envBuilder.Build(QueueNodeStatus, payload)
	if err != nil {
		t.Fatalf("Build envelope: %v", err)
	}
	if env.Compression != "gzip" {
		t.Fatalf("expected gzip compression to kick in, got compression=%q", env.Compression)
	}

	if err := pub.PublishBatch(ctx, QueueNodeStatus, []Envelope{env}); err != nil {
		t.Fatalf("PublishBatch: %v", err)
	}

	out, err := client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:            aws.String(queueURL),
		MaxNumberOfMessages: 1,
		WaitTimeSeconds:     5,
	})
	if err != nil {
		t.Fatalf("ReceiveMessage: %v", err)
	}
	if len(out.Messages) != 1 {
		t.Fatalf("expected 1 message on fleet-node-status, got %d", len(out.Messages))
	}

	var got Envelope
	if err := json.Unmarshal([]byte(*out.Messages[0].Body), &got); err != nil {
		t.Fatalf("unmarshal received body: %v", err)
	}
	if got.Compression != "gzip" || got.PayloadEncoded == "" {
		t.Fatalf("expected received envelope to still carry gzip payload_encoded, got compression=%q payload_encoded_len=%d", got.Compression, len(got.PayloadEncoded))
	}

	_, _ = client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(queueURL),
		ReceiptHandle: out.Messages[0].ReceiptHandle,
	})
}
