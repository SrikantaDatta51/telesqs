package main

import "sort"

// outboundMessage is a fully-built payload ready for envelope wrapping and
// publishing to the given queue.
type outboundMessage struct {
	Queue   Queue
	Node    string
	Payload map[string]interface{}
}

// healthWindow accumulates check results for one node between flushes.
type healthWindow struct {
	node, az, cluster string
	checks            map[string]map[string]interface{}
}

// Aggregator merges health-check metrics per node over a flush window
// (mirrors telegraf.conf's flush_interval) into one fleet-health-events
// message per node per window, matching the "checks" map documented in
// docs/sqs-topic-mapping.md. node_status metrics are heartbeats and are
// forwarded immediately by Ingest instead of being windowed.
//
// This does not recompute health_score/health_status -- that scoring lives
// in the processors.starlark stage of the aggregator-path Telegraf config
// (pipeline/telegraf_configs/collector.toml), a different instance from the
// direct-to-SQS telegraf.conf this adapter serves. It forwards whatever
// check fields Telegraf's exec-script inputs actually produced.
type Aggregator struct {
	windows map[string]*healthWindow
}

func NewAggregator() *Aggregator {
	return &Aggregator{windows: make(map[string]*healthWindow)}
}

// Ingest processes one metric. node_status produces an immediate outbound
// message; health-check metrics are buffered into the node's current window
// and Ingest returns nil for them (they surface later via Flush).
func (a *Aggregator) Ingest(m Metric) []outboundMessage {
	queue := routeMetric(m.Name)
	if queue == QueueNone {
		return nil
	}

	node := m.Tags["node"]

	if queue == QueueNodeStatus {
		payload := map[string]interface{}{
			"node":    node,
			"az":      m.Tags["az"],
			"cluster": m.Tags["cluster"],
		}
		for k, v := range m.Fields {
			payload[k] = v
		}
		return []outboundMessage{{Queue: QueueNodeStatus, Node: node, Payload: payload}}
	}

	w, ok := a.windows[node]
	if !ok {
		w = &healthWindow{
			node:    node,
			az:      m.Tags["az"],
			cluster: m.Tags["cluster"],
			checks:  make(map[string]map[string]interface{}),
		}
		a.windows[node] = w
	}

	checkName := m.Tags["check_name"]
	if checkName == "" {
		checkName = m.Name
	}
	entry := make(map[string]interface{}, len(m.Fields))
	for _, k := range []string{"status", "value", "threshold", "unit"} {
		if v, present := m.Fields[k]; present {
			entry[k] = v
		}
	}
	w.checks[checkName] = entry
	return nil
}

// Flush emits one fleet-health-events message per node with checks
// accumulated since the last Flush, then clears all windows.
func (a *Aggregator) Flush() []outboundMessage {
	if len(a.windows) == 0 {
		return nil
	}
	nodes := make([]string, 0, len(a.windows))
	for node := range a.windows {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes) // deterministic order for tests/dry-run output

	msgs := make([]outboundMessage, 0, len(nodes))
	for _, node := range nodes {
		w := a.windows[node]
		msgs = append(msgs, outboundMessage{
			Queue: QueueHealthEvents,
			Node:  node,
			Payload: map[string]interface{}{
				"node":    w.node,
				"az":      w.az,
				"cluster": w.cluster,
				"checks":  w.checks,
			},
		})
	}
	a.windows = make(map[string]*healthWindow)
	return msgs
}
