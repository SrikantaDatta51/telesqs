package telesqs

import (
	"reflect"
	"testing"
)

func TestAggregator_NodeStatusPassesThroughImmediately(t *testing.T) {
	a := NewAggregator(nil, false, 0)
	msgs := a.Ingest(Metric{
		Name: "node_status",
		Tags: map[string]string{"node": "dgx-001", "az": "az1", "cluster": "c1"},
		Fields: map[string]interface{}{
			"status":         "healthy",
			"uptime_seconds": float64(12345),
		},
	})
	if len(msgs) != 1 {
		t.Fatalf("expected 1 immediate message, got %d", len(msgs))
	}
	m := msgs[0]
	if m.Queue != QueueNodeStatus || m.Node != "dgx-001" {
		t.Fatalf("unexpected message: %+v", m)
	}
	if m.Payload["status"] != "healthy" {
		t.Fatalf("expected status field forwarded, got %+v", m.Payload)
	}
	// Nothing should remain buffered for a later flush.
	if flushed := a.Flush(); len(flushed) != 0 {
		t.Fatalf("expected nothing buffered after node_status, got %+v", flushed)
	}
}

func TestAggregator_HealthChecksWindowUntilFlush(t *testing.T) {
	a := NewAggregator(nil, false, 0)

	if msgs := a.Ingest(Metric{
		Name:   "gpu_health",
		Tags:   map[string]string{"node": "dgx-001", "az": "az1", "cluster": "c1", "check_name": "gpu_ecc_sbe"},
		Fields: map[string]interface{}{"status": "ok", "value": float64(0)},
	}); msgs != nil {
		t.Fatalf("expected nil (buffered) return from Ingest, got %+v", msgs)
	}

	a.Ingest(Metric{
		Name:   "ib_health",
		Tags:   map[string]string{"node": "dgx-001", "check_name": "ib_link_state"},
		Fields: map[string]interface{}{"status": "up"},
	})
	a.Ingest(Metric{
		Name:   "gpu_health",
		Tags:   map[string]string{"node": "dgx-002", "check_name": "gpu_ecc_sbe"},
		Fields: map[string]interface{}{"status": "ok"},
	})

	flushed := a.Flush()
	if len(flushed) != 2 {
		t.Fatalf("expected one message per node (2 nodes), got %d", len(flushed))
	}
	// Flush sorts nodes for determinism.
	if flushed[0].Node != "dgx-001" || flushed[1].Node != "dgx-002" {
		t.Fatalf("expected sorted node order, got %s then %s", flushed[0].Node, flushed[1].Node)
	}
	checks, ok := flushed[0].Payload["checks"].(map[string]map[string]interface{})
	if !ok {
		t.Fatalf("expected checks map in payload, got %T", flushed[0].Payload["checks"])
	}
	if len(checks) != 2 {
		t.Fatalf("expected 2 merged checks for dgx-001, got %d: %+v", len(checks), checks)
	}
	if !reflect.DeepEqual(checks["gpu_ecc_sbe"], map[string]interface{}{"status": "ok", "value": float64(0)}) {
		t.Fatalf("unexpected gpu_ecc_sbe entry: %+v", checks["gpu_ecc_sbe"])
	}

	// A second flush with nothing new ingested should be empty.
	if again := a.Flush(); len(again) != 0 {
		t.Fatalf("expected empty flush after windows cleared, got %+v", again)
	}
}

func TestAggregator_UnknownMetricDropped(t *testing.T) {
	a := NewAggregator(nil, false, 0)
	if msgs := a.Ingest(Metric{Name: "cpu_usage", Tags: map[string]string{"node": "dgx-001"}}); msgs != nil {
		t.Fatalf("expected nil for unrouted metric, got %+v", msgs)
	}
	if flushed := a.Flush(); len(flushed) != 0 {
		t.Fatalf("expected nothing buffered for an unrouted metric, got %+v", flushed)
	}
}
