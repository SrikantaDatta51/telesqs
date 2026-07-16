package main

// Queue is one of the two outbound SQS queues this adapter can route to.
type Queue int

const (
	QueueNone Queue = iota
	QueueHealthEvents
	QueueNodeStatus
)

// healthCheckMetricNames matches the namepass list on the fleet-health-events
// outputs.sqs block in docs/telegraf/telegraf.conf.
var healthCheckMetricNames = map[string]bool{
	"gpu_health":         true,
	"ib_health":          true,
	"nfs_health":         true,
	"bmc_health":         true,
	"node_health":        true,
	"fleet_health_probe": true,
}

// routeMetric maps a metric name to a target queue, mirroring the namepass
// lists already present in docs/telegraf/telegraf.conf. Unknown names route
// to QueueNone and are dropped upstream.
func routeMetric(name string) Queue {
	if name == "node_status" {
		return QueueNodeStatus
	}
	if healthCheckMetricNames[name] {
		return QueueHealthEvents
	}
	return QueueNone
}
