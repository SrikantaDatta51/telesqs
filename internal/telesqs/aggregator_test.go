package telesqs

import (
	"reflect"
	"testing"
)

func TestAggregator_ImmediateQueueDispatchedRightAway(t *testing.T) {
	queues := []QueueConfig{
		{Name: "fleet-node-status", URL: "https://example/node-status", Match: MatchRule{Metrics: []string{"node_status"}}},
	}
	a := NewAggregator(queues, 0)

	msgs := a.Ingest(Metric{
		Name: "node_status",
		Tags: map[string]string{"node": "dgx-001", "az": "az1"},
		Fields: map[string]interface{}{
			"status":         "healthy",
			"uptime_seconds": float64(12345),
		},
	})
	if len(msgs) != 1 {
		t.Fatalf("expected 1 immediate message, got %d", len(msgs))
	}
	m := msgs[0]
	if m.QueueName != "fleet-node-status" || m.Node != "dgx-001" {
		t.Fatalf("unexpected message: %+v", m)
	}
	if m.Payload["status"] != "healthy" || m.Payload["az"] != "az1" {
		t.Fatalf("expected tags/fields merged generically, got %+v", m.Payload)
	}

	if flushed := a.Flush(); len(flushed) != 0 {
		t.Fatalf("expected nothing buffered after an immediate-only dispatch, got %+v", flushed)
	}
}

func TestAggregator_WindowedQueueMergesUntilFlush(t *testing.T) {
	queues := []QueueConfig{
		{
			Name:   "fleet-health-events",
			URL:    "https://example/health-events",
			Window: true,
			Match:  MatchRule{Metrics: []string{"gpu_health", "ib_health"}},
		},
	}
	a := NewAggregator(queues, 0)

	if msgs := a.Ingest(Metric{
		Name:   "gpu_health",
		Tags:   map[string]string{"node": "dgx-001", "az": "az1", "check_name": "gpu_ecc_sbe"},
		Fields: map[string]interface{}{"status": "ok", "value": float64(0)},
	}); msgs != nil {
		t.Fatalf("expected nil (buffered) return from Ingest, got %+v", msgs)
	}

	if msgs := a.Ingest(Metric{
		Name:   "ib_health",
		Tags:   map[string]string{"node": "dgx-001", "check_name": "ib_link_state"},
		Fields: map[string]interface{}{"status": "ok"},
	}); msgs != nil {
		t.Fatalf("expected nil (buffered) return from Ingest, got %+v", msgs)
	}

	a.Ingest(Metric{
		Name:   "gpu_health",
		Tags:   map[string]string{"node": "dgx-002", "check_name": "gpu_ecc_sbe"},
		Fields: map[string]interface{}{"status": "ok", "value": float64(1)},
	})

	flushed := a.Flush()
	if len(flushed) != 2 {
		t.Fatalf("expected 2 flushed messages (one per node), got %d: %+v", len(flushed), flushed)
	}
	if flushed[0].Node != "dgx-001" || flushed[1].Node != "dgx-002" {
		t.Fatalf("expected sorted node order dgx-001, dgx-002, got %s, %s", flushed[0].Node, flushed[1].Node)
	}

	checks, ok := flushed[0].Payload["checks"].(map[string]map[string]interface{})
	if !ok {
		t.Fatalf("expected checks map, got %T: %+v", flushed[0].Payload["checks"], flushed[0].Payload)
	}
	if len(checks) != 2 {
		t.Fatalf("expected 2 merged checks for dgx-001, got %d: %+v", len(checks), checks)
	}
	if !reflect.DeepEqual(checks["gpu_ecc_sbe"], map[string]interface{}{"status": "ok", "value": float64(0)}) {
		t.Fatalf("unexpected gpu_ecc_sbe entry: %+v", checks["gpu_ecc_sbe"])
	}
	if flushed[0].Payload["az"] != "az1" {
		t.Fatalf("expected non-node tags merged into windowed payload, got %+v", flushed[0].Payload)
	}

	if again := a.Flush(); len(again) != 0 {
		t.Fatalf("expected windows cleared after flush, got %+v", again)
	}
}

func TestAggregator_UnmatchedMetricDropped(t *testing.T) {
	queues := []QueueConfig{
		{Name: "fleet-node-status", URL: "https://example/node-status", Match: MatchRule{Metrics: []string{"node_status"}}},
	}
	a := NewAggregator(queues, 0)
	if msgs := a.Ingest(Metric{Name: "cpu_usage", Tags: map[string]string{"node": "dgx-001"}}); msgs != nil {
		t.Fatalf("expected nil for a metric matching no queue, got %+v", msgs)
	}
	if flushed := a.Flush(); len(flushed) != 0 {
		t.Fatalf("expected nothing buffered for an unmatched metric, got %+v", flushed)
	}
}

// TestAggregator_ThresholdEscalationFeedsSecondQueue mirrors the worked
// example in config.yaml: the same gpu_health metric feeds both the
// windowed fleet-health-events queue and, only when its value crosses 90,
// an immediate escalation to fleet-alerts-critical.
func TestAggregator_ThresholdEscalationFeedsSecondQueue(t *testing.T) {
	queues := []QueueConfig{
		{Name: "fleet-health-events", URL: "https://example/health-events", Window: true, Match: MatchRule{Metrics: []string{"gpu_health"}}},
		{Name: "fleet-alerts-critical", URL: "https://example/critical", Match: MatchRule{Metrics: []string{"gpu_health"}, Field: "value", Operator: ">", Threshold: 90}},
	}
	a := NewAggregator(queues, 0)

	msgs := a.Ingest(Metric{
		Name:   "gpu_health",
		Tags:   map[string]string{"node": "dgx-001", "check_name": "gpu_ecc_sbe"},
		Fields: map[string]interface{}{"status": "ok", "value": float64(95)},
	})
	if len(msgs) != 1 {
		t.Fatalf("expected exactly 1 immediate escalation message, got %d: %+v", len(msgs), msgs)
	}
	if msgs[0].QueueName != "fleet-alerts-critical" {
		t.Fatalf("expected escalation to fleet-alerts-critical, got %q", msgs[0].QueueName)
	}
	if msgs[0].Payload["value"] != float64(95) {
		t.Fatalf("expected escalation payload to carry the triggering value, got %+v", msgs[0].Payload)
	}

	belowThreshold := a.Ingest(Metric{
		Name:   "gpu_health",
		Tags:   map[string]string{"node": "dgx-002", "check_name": "gpu_ecc_sbe"},
		Fields: map[string]interface{}{"status": "ok", "value": float64(10)},
	})
	if len(belowThreshold) != 0 {
		t.Fatalf("expected no escalation below threshold, got %+v", belowThreshold)
	}

	flushed := a.Flush()
	if len(flushed) != 2 {
		t.Fatalf("expected both nodes windowed into fleet-health-events, got %d: %+v", len(flushed), flushed)
	}
	for _, m := range flushed {
		if m.QueueName != "fleet-health-events" {
			t.Fatalf("expected windowed messages on fleet-health-events, got %q", m.QueueName)
		}
	}
}

func TestAggregator_StaleNodeDownThenUp(t *testing.T) {
	queues := []QueueConfig{
		{Name: "fleet-node-status", URL: "https://example/node-status", Match: MatchRule{Metrics: []string{"node_status"}}},
	}
	a := NewAggregator(queues, 2)

	a.Ingest(Metric{Name: "node_status", Tags: map[string]string{"node": "dgx-001"}, Fields: map[string]interface{}{"status": "healthy"}})

	if msgs := a.Flush(); len(msgs) != 0 {
		t.Fatalf("expected no DOWN yet on cycle 1, got %+v", msgs)
	}

	msgs := a.Flush() // cycle 2: missed 2 consecutive windows -> DOWN
	if len(msgs) != 1 || msgs[0].Payload["status"] != "DOWN" {
		t.Fatalf("expected 1 DOWN message, got %+v", msgs)
	}
	if msgs[0].QueueName != "fleet-node-status" {
		t.Fatalf("expected DOWN dispatched through the node_status queue match, got %q", msgs[0].QueueName)
	}

	upMsgs := a.Ingest(Metric{Name: "node_status", Tags: map[string]string{"node": "dgx-001"}, Fields: map[string]interface{}{"status": "healthy"}})
	foundUp := false
	for _, m := range upMsgs {
		if m.Payload["status"] == "UP" {
			foundUp = true
		}
	}
	if !foundUp {
		t.Fatalf("expected an UP recovery message once the node reports again, got %+v", upMsgs)
	}
}
