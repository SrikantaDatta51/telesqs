package telesqs

import "testing"

func TestRouteMetric(t *testing.T) {
	cases := []struct {
		name string
		want Queue
	}{
		{"node_status", QueueNodeStatus},
		{"gpu_health", QueueHealthEvents},
		{"ib_health", QueueHealthEvents},
		{"nfs_health", QueueHealthEvents},
		{"bmc_health", QueueHealthEvents},
		{"node_health", QueueHealthEvents},
		{"fleet_health_probe", QueueHealthEvents},
		{"cpu_usage", QueueNone},
		{"", QueueNone},
	}
	for _, c := range cases {
		if got := routeMetric(c.name); got != c.want {
			t.Errorf("routeMetric(%q) = %v, want %v", c.name, got, c.want)
		}
	}
}
