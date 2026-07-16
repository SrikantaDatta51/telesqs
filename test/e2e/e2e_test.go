//go:build e2e

// Package e2e drives the real, compiled telesqs binary as a subprocess and
// verifies messages land in a real (ElasticMQ-emulated) SQS queue — the only
// test in this repo that exercises main.go itself rather than internal
// package functions directly. Requires `docker compose up -d` first (see
// Makefile's test-e2e target).
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/SrikantaDatta51/telesqs/internal/telesqs"
)

// maxCapturedOutput bounds how much subprocess stderr a failing test dumps
// into the test log — the same "snip, don't flood" discipline logging.go
// applies to telesqs's own runtime logs.
const maxCapturedOutput = 4000

func snip(b []byte) string {
	if len(b) <= maxCapturedOutput {
		return string(b)
	}
	return string(b[:maxCapturedOutput]) + fmt.Sprintf("...[snipped %d bytes]", len(b)-maxCapturedOutput)
}

func endpoint() string {
	if v := os.Getenv("SQS_ENDPOINT_URL"); v != "" {
		return v
	}
	return "http://localhost:9324"
}

func queueURL(name string) string {
	return endpoint() + "/100010001000/" + name
}

// buildBinary compiles cmd/telesqs fresh into a temp dir so the e2e test
// always exercises the current source tree, not a stale local build.
func buildBinary(t *testing.T) string {
	t.Helper()
	moduleRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve module root: %v", err)
	}
	binPath := filepath.Join(t.TempDir(), "telesqs")

	cmd := exec.Command("go", "build", "-o", binPath, "./cmd/telesqs")
	cmd.Dir = moduleRoot
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go build ./cmd/telesqs failed: %v\n%s", err, snip(out))
	}
	return binPath
}

// writeConfig writes a YAML config equivalent to the old hardcoded env vars:
// one windowed route for the two health-check metric names, and one
// immediate route for node_status. This is the same config-driven routing
// model documented in config.yaml at the repo root.
func writeConfig(t *testing.T) string {
	t.Helper()
	yaml := fmt.Sprintf(`
queues:
  - name: fleet-health-events
    url: %q
    window: true
    ttl_seconds: 120
    match:
      metrics: ["gpu_health", "ib_health"]
  - name: fleet-node-status
    url: %q
    ttl_seconds: 60
    match:
      metrics: ["node_status"]

flush_interval_seconds: 60
`, queueURL("fleet-health-events"), queueURL("fleet-node-status"))

	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0o644); err != nil {
		t.Fatalf("write config.yaml: %v", err)
	}
	return path
}

func TestE2E_NodeStatusAndHealthEventsRoundTrip(t *testing.T) {
	binPath := buildBinary(t)
	configPath := writeConfig(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	node := fmt.Sprintf("dgx-e2e-%d", time.Now().UnixNano())

	cmd := exec.CommandContext(ctx, binPath)
	cmd.Env = append(os.Environ(),
		"AWS_DEFAULT_REGION=us-east-1",
		"AWS_ACCESS_KEY_ID=test",
		"AWS_SECRET_ACCESS_KEY=test",
		"SQS_ENDPOINT_URL="+endpoint(),
		"TELESQS_CONFIG="+configPath,
		"LOG_LEVEL=error",
	)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("StdinPipe: %v", err)
	}
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf

	if err := cmd.Start(); err != nil {
		t.Fatalf("start telesqs binary: %v", err)
	}

	lines := []string{
		fmt.Sprintf(`{"name":"node_status","tags":{"node":%q,"az":"az1","cluster":"e2e"},"fields":{"uptime_s":12345},"timestamp":%d}`, node, time.Now().Unix()),
		fmt.Sprintf(`{"name":"gpu_health","tags":{"node":%q,"check_name":"gpu_health"},"fields":{"status":"OK"},"timestamp":%d}`, node, time.Now().Unix()),
		fmt.Sprintf(`{"name":"ib_health","tags":{"node":%q,"check_name":"ib_health"},"fields":{"status":"OK"},"timestamp":%d}`, node, time.Now().Unix()),
	}
	if _, err := stdin.Write([]byte(strings.Join(lines, "\n") + "\n")); err != nil {
		t.Fatalf("write metrics to stdin: %v", err)
	}
	// Closing stdin ends telesqs's metrics channel, which triggers a final
	// Flush() and clean exit in main.go — no signal needed.
	if err := stdin.Close(); err != nil {
		t.Fatalf("close stdin: %v", err)
	}

	if err := cmd.Wait(); err != nil {
		t.Fatalf("telesqs exited with error: %v\nstderr:\n%s", err, snip(stderrBuf.Bytes()))
	}

	client, err := telesqs.NewSQSClient(ctx, "us-east-1", endpoint())
	if err != nil {
		t.Fatalf("NewSQSClient: %v", err)
	}

	// node_status is forwarded immediately (not windowed) — expect exactly
	// one message with this node's uptime field.
	nodeMsg := receiveMatching(t, ctx, client, queueURL("fleet-node-status"), node)
	var nodeEnv telesqs.Envelope
	if err := json.Unmarshal([]byte(nodeMsg), &nodeEnv); err != nil {
		t.Fatalf("unmarshal node-status envelope: %v", err)
	}
	var nodePayload map[string]interface{}
	if err := json.Unmarshal(nodeEnv.Payload, &nodePayload); err != nil {
		t.Fatalf("unmarshal node-status payload: %v", err)
	}
	if nodePayload["node"] != node {
		t.Fatalf("node-status payload node mismatch: got %v want %q", nodePayload["node"], node)
	}

	// The two health-check metrics should have been merged into one
	// fleet-health-events message (windowed, flushed on stdin close).
	healthMsg := receiveMatching(t, ctx, client, queueURL("fleet-health-events"), node)
	var healthEnv telesqs.Envelope
	if err := json.Unmarshal([]byte(healthMsg), &healthEnv); err != nil {
		t.Fatalf("unmarshal health-events envelope: %v", err)
	}
	var healthPayload map[string]interface{}
	if err := json.Unmarshal(healthEnv.Payload, &healthPayload); err != nil {
		t.Fatalf("unmarshal health-events payload: %v", err)
	}
	checks, ok := healthPayload["checks"].(map[string]interface{})
	if !ok {
		t.Fatalf("expected checks map in health-events payload, got %T", healthPayload["checks"])
	}
	for _, name := range []string{"gpu_health", "ib_health"} {
		if _, present := checks[name]; !present {
			t.Errorf("expected checks[%q] present, checks=%v", name, checks)
		}
	}
}

// receiveMatching polls the given queue (a few short receives, since
// ElasticMQ's WaitTimeSeconds long-poll can return early/empty) for a message
// whose body contains needle, deleting and returning it. Fails the test if
// none arrives within the timeout.
func receiveMatching(t *testing.T, ctx context.Context, client *sqs.Client, url, needle string) string {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		out, err := client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl:            aws.String(url),
			MaxNumberOfMessages: 10,
			WaitTimeSeconds:     2,
		})
		if err != nil {
			t.Fatalf("ReceiveMessage(%s): %v", url, err)
		}
		for _, m := range out.Messages {
			if strings.Contains(*m.Body, needle) {
				_, _ = client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
					QueueUrl:      aws.String(url),
					ReceiptHandle: m.ReceiptHandle,
				})
				return *m.Body
			}
		}
	}
	t.Fatalf("no message containing %q arrived on %s within timeout", needle, url)
	return ""
}
