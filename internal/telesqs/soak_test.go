package telesqs

import (
	"fmt"
	"os"
	"runtime"
	"testing"
)

// TestSoak_SustainedFleetLoadStableMemory drives the decode->dispatch
// pipeline with several minutes' worth of a 179-node fleet's metric volume
// compressed into a single tight loop, and asserts heap growth stays bounded.
// This is the non-functional counterpart to the aggregator unit tests: it
// isn't checking correctness of any one message, it's checking the
// pipeline doesn't leak under sustained volume.
//
// Opt-in only (SOAK=1) so a plain `go test ./...` stays fast; run
// explicitly with: SOAK=1 go test -run TestSoak -v ./...
func TestSoak_SustainedFleetLoadStableMemory(t *testing.T) {
	if os.Getenv("SOAK") != "1" {
		t.Skip("skipping soak test; set SOAK=1 to run")
	}

	const nodes = 179
	const roundsPerNode = 2000 // ~ a long sustained run's worth of health-check cycles
	checkNames := []string{"gpu_health", "ib_health", "nfs_health", "bmc_health", "node_health"}

	queues := []QueueConfig{
		{Name: "fleet-health-events", URL: "https://example/health-events", Window: true, TTLSeconds: 120, Match: MatchRule{Metrics: checkNames}},
		{Name: "fleet-node-status", URL: "https://example/node-status", TTLSeconds: 60, Match: MatchRule{Metrics: []string{"node_status"}}},
	}
	agg := NewAggregator(queues, 0)
	envBuilder := NewEnvelopeBuilder(8 * 1024)

	var m0, m1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m0)

	sent := 0
	for round := 0; round < roundsPerNode; round++ {
		for n := 0; n < nodes; n++ {
			node := fmt.Sprintf("dgx-%03d", n)
			for _, check := range checkNames {
				agg.Ingest(Metric{
					Name:   check,
					Tags:   map[string]string{"node": node, "az": "az1", "check_name": check},
					Fields: map[string]interface{}{"status": "ok", "value": float64(round % 100)},
				})
			}
			for _, m := range agg.Ingest(Metric{
				Name:   "node_status",
				Tags:   map[string]string{"node": node, "az": "az1"},
				Fields: map[string]interface{}{"status": "healthy", "uptime_seconds": float64(round)},
			}) {
				if _, err := envBuilder.Build(m.TTLSeconds, m.Payload); err != nil {
					t.Fatalf("envelope build failed: %v", err)
				}
				sent++
			}
		}
		for _, m := range agg.Flush() {
			if _, err := envBuilder.Build(m.TTLSeconds, m.Payload); err != nil {
				t.Fatalf("envelope build failed: %v", err)
			}
			sent++
		}
	}

	runtime.GC()
	runtime.ReadMemStats(&m1)

	// Windows are cleared on every Flush, so heap growth should be
	// dominated by GC noise, not accumulation. 50MB is a generous ceiling
	// for this workload's actual footprint (a handful of KB per node).
	grownMB := float64(int64(m1.HeapAlloc)-int64(m0.HeapAlloc)) / (1024 * 1024)
	t.Logf("processed %d envelopes across %d rounds x %d nodes; heap grew %.1fMB", sent, roundsPerNode, nodes, grownMB)
	if grownMB > 50 {
		t.Fatalf("heap grew %.1fMB across sustained load; suspect a leak (windows not being cleared, or channel buildup)", grownMB)
	}

	if leftover := agg.Flush(); len(leftover) != 0 {
		t.Fatalf("expected no leftover buffered windows after final flush, got %d", len(leftover))
	}
}
