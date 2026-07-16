package telesqs

import (
	"fmt"
	"sort"
)

// OutboundMessage is a fully-built payload ready for envelope wrapping and
// publishing to the given queue.
type OutboundMessage struct {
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
// It also does two things beyond the base v0.1 scope:
//
//  1. Reroute escalation (rules.go): if a RerouteRule matches a metric's
//     name + tag/field value, Ingest emits an ADDITIONAL lightweight message
//     to the rule's target queue, on top of the metric's normal message.
//  2. Stale-node detection: telesqs sits behind a single, centralized
//     Telegraf instance on the BCM head node (role = "bcm-head-node" in
//     telegraf.conf) that fans exec-script checks out across the whole
//     fleet every cycle — it is not one Telegraf per compute node. That
//     means telesqs sees every node's data each window, so a node that
//     stops appearing entirely (not just failing a check, but vanishing
//     from the stream) is a real, visible signal it can act on. After
//     missedThreshold consecutive Flush windows with no metric bearing that
//     node's tag, Flush synthesizes one fleet-node-status "DOWN" message
//     (and, symmetrically, one "UP" message the moment the node reports
//     again) so a total silence never passes through unnoticed.
//
// This does not recompute health_score/health_status -- that scoring lives
// in the processors.starlark stage of the aggregator-path Telegraf config
// (pipeline/telegraf_configs/collector.toml), a different instance from the
// direct-to-SQS telegraf.conf this adapter serves. It forwards whatever
// check fields Telegraf's exec-script inputs actually produced.
type Aggregator struct {
	windows      map[string]*healthWindow
	rerouteRules []RerouteRule

	lastSeenCycle   map[string]int
	down            map[string]bool
	cycle           int
	missedThreshold int
}

// NewAggregator builds an Aggregator. rules may be nil (no escalation).
// criticalConfigured must reflect whether SQS_CRITICAL_ALERTS_QUEUE_URL is
// actually set — rules targeting the critical queue are dropped (logged
// once) rather than silently producing messages with nowhere to publish.
// staleThreshold <= 0 uses the default of 3 consecutive missed windows.
func NewAggregator(rules []RerouteRule, criticalConfigured bool, staleThreshold int) *Aggregator {
	if !criticalConfigured {
		var kept []RerouteRule
		for _, r := range rules {
			if r.Target == QueueCritical {
				logf("[error] REROUTE_RULES rule (metric=%q key=%q value=%q) targets the critical-alerts queue, but SQS_CRITICAL_ALERTS_QUEUE_URL is not set; ignoring this rule", r.MetricName, r.Key, r.Value)
				continue
			}
			kept = append(kept, r)
		}
		rules = kept
	}
	if staleThreshold <= 0 {
		staleThreshold = 3
	}
	return &Aggregator{
		windows:         make(map[string]*healthWindow),
		rerouteRules:    rules,
		lastSeenCycle:   make(map[string]int),
		down:            make(map[string]bool),
		missedThreshold: staleThreshold,
	}
}

// Ingest processes one metric. node_status produces an immediate outbound
// message; health-check metrics are buffered into the node's current window
// and surfaced later via Flush. Either may also produce an additional
// escalation message (reroute match) and/or a recovery message (if this
// node was previously marked down).
func (a *Aggregator) Ingest(m Metric) []OutboundMessage {
	node := m.Tags["node"]
	var out []OutboundMessage

	if node != "" {
		a.lastSeenCycle[node] = a.cycle
		if a.down[node] {
			delete(a.down, node)
			out = append(out, OutboundMessage{
				Queue: QueueNodeStatus,
				Node:  node,
				Payload: map[string]interface{}{
					"node":   node,
					"status": "UP",
					"reason": "node resumed reporting metrics after being marked down",
				},
			})
		}
	}

	if rule, matched := matchReroute(m.Name, m.Tags, m.Fields, a.rerouteRules); matched {
		out = append(out, OutboundMessage{
			Queue: rule.Target,
			Node:  node,
			Payload: map[string]interface{}{
				"node":          node,
				"metric":        m.Name,
				"matched_key":   rule.Key,
				"matched_value": rule.Value,
				"tags":          m.Tags,
				"fields":        m.Fields,
				"reason":        "escalated by reroute rule",
			},
		})
	}

	queue := routeMetric(m.Name)
	if queue == QueueNone {
		return out
	}

	if queue == QueueNodeStatus {
		payload := map[string]interface{}{
			"node":    node,
			"az":      m.Tags["az"],
			"cluster": m.Tags["cluster"],
		}
		for k, v := range m.Fields {
			payload[k] = v
		}
		return append(out, OutboundMessage{Queue: QueueNodeStatus, Node: node, Payload: payload})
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
	return out
}

// Flush emits one fleet-health-events message per node with checks
// accumulated since the last Flush, then clears all windows. It also
// advances the stale-node cycle counter and synthesizes a DOWN message for
// any previously-seen node that's missed missedThreshold consecutive
// flushes (see the Aggregator doc comment).
func (a *Aggregator) Flush() []OutboundMessage {
	a.cycle++

	var msgs []OutboundMessage
	if len(a.windows) > 0 {
		nodes := make([]string, 0, len(a.windows))
		for node := range a.windows {
			nodes = append(nodes, node)
		}
		sort.Strings(nodes) // deterministic order for tests/dry-run output

		for _, node := range nodes {
			w := a.windows[node]
			msgs = append(msgs, OutboundMessage{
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
	}

	staleNodes := make([]string, 0)
	for node, seenCycle := range a.lastSeenCycle {
		if a.down[node] {
			continue
		}
		if a.cycle-seenCycle >= a.missedThreshold {
			staleNodes = append(staleNodes, node)
		}
	}
	sort.Strings(staleNodes)
	for _, node := range staleNodes {
		a.down[node] = true
		payload := map[string]interface{}{
			"node":   node,
			"status": "DOWN",
			"reason": fmt.Sprintf("no metrics received for %d consecutive flush windows", a.missedThreshold),
		}
		msgs = append(msgs, OutboundMessage{Queue: QueueNodeStatus, Node: node, Payload: payload})
		if rule, matched := matchReroute("node_status", map[string]string{"node": node}, map[string]interface{}{"status": "DOWN"}, a.rerouteRules); matched {
			msgs = append(msgs, OutboundMessage{Queue: rule.Target, Node: node, Payload: payload})
		}
	}

	return msgs
}
