package telesqs

import (
	"strings"
	"testing"
)

func TestDecodeMetrics(t *testing.T) {
	input := `{"name":"node_status","tags":{"node":"dgx-001"},"fields":{"status":"healthy"},"timestamp":1700000000}
not valid json
{"name":"gpu_health","tags":{"node":"dgx-002"},"fields":{"status":"ok"},"timestamp":1700000001}
`
	out := DecodeMetrics(strings.NewReader(input))

	var got []Metric
	for m := range out {
		got = append(got, m)
	}

	if len(got) != 2 {
		t.Fatalf("expected 2 decoded metrics (malformed line dropped), got %d: %+v", len(got), got)
	}
	if got[0].Name != "node_status" || got[0].Tags["node"] != "dgx-001" {
		t.Fatalf("unexpected first metric: %+v", got[0])
	}
	if got[1].Name != "gpu_health" || got[1].Tags["node"] != "dgx-002" {
		t.Fatalf("unexpected second metric: %+v", got[1])
	}
}
