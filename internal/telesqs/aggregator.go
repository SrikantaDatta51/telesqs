package telesqs

import (
	"fmt"
	"sort"
)

// OutboundMessage is a fully-built payload ready for envelope wrapping and
// publishing to the named queue.
type OutboundMessage struct {
	QueueName  string
	Node       string
	TTLSeconds int
	Payload    map[string]interface{}
}

type windowKey struct {
	queue string
	node  string
}

// healthWindow accumulates metrics matching one windowed queue entry, for
// one node, between flushes.
type healthWindow struct {
	node       string
	tags       map[string]string
	checks     map[string]map[string]interface{}
	ttlSeconds int
}

// Aggregator dispatches each incoming metric to every configured queue
// whose Match rule fires for it (see queues.go), merging matches into a
// per-node window when the queue entry has Window set, or emitting them
// immediately otherwise. The same dispatch logic is reused for both
// ordinary metrics (Ingest) and synthetic node_status events (stale-node
// detection in Flush), so there is exactly one place that decides which
// queue(s) a piece of data goes to.
//
// Beyond plain dispatch, Aggregator also does stale-node detection: telesqs
// is fed by a single, centralized Telegraf instance that fans exec-script
// health checks out across the whole fleet every cycle, rather than one
// Telegraf process per node. That means every node's data should appear in
// every window, so a node that stops appearing entirely (not just failing
// one check, but vanishing from the stream) is a real, visible signal
// telesqs can act on. After missedThreshold consecutive Flush windows with
// no metric bearing that node's tag, Flush synthesizes one node_status
// "DOWN" event (dispatched through the same queue-matching logic as any
// other metric), and a symmetric "UP" event the moment the node reports
// again, so total silence never passes through unnoticed.
type Aggregator struct {
	queues  []QueueConfig
	windows map[windowKey]*healthWindow

	lastSeenCycle   map[string]int
	down            map[string]bool
	cycle           int
	missedThreshold int
}

// NewAggregator builds an Aggregator from the queue configuration loaded
// from YAML. staleThreshold <= 0 uses the default of 3 consecutive missed
// windows.
func NewAggregator(queues []QueueConfig, staleThreshold int) *Aggregator {
	if staleThreshold <= 0 {
		staleThreshold = 3
	}
	return &Aggregator{
		queues:          queues,
		windows:         make(map[windowKey]*healthWindow),
		lastSeenCycle:   make(map[string]int),
		down:            make(map[string]bool),
		missedThreshold: staleThreshold,
	}
}

// Ingest processes one metric: it records the reporting node as seen (for
// stale-node detection), fires a recovery "UP" event if the node had
// previously been marked down, then dispatches the metric itself to every
// matching queue.
func (a *Aggregator) Ingest(m Metric) []OutboundMessage {
	node := m.Tags["node"]
	var out []OutboundMessage

	if node != "" {
		a.lastSeenCycle[node] = a.cycle
		if a.down[node] {
			delete(a.down, node)
			out = append(out, a.dispatch("node_status", node, map[string]string{"node": node}, map[string]interface{}{
				"status": "UP",
				"reason": "node resumed reporting metrics after being marked down",
			})...)
		}
	}

	return append(out, a.dispatch(m.Name, node, m.Tags, m.Fields)...)
}

// dispatch evaluates every configured queue's Match rule against (name,
// tags, fields) and either merges the match into a window or returns it as
// an immediate OutboundMessage.
func (a *Aggregator) dispatch(name, node string, tags map[string]string, fields map[string]interface{}) []OutboundMessage {
	var out []OutboundMessage
	for _, q := range a.queues {
		if !q.Match.Matches(name, tags, fields) {
			continue
		}
		if q.Window {
			a.mergeWindow(q, name, node, tags, fields)
			continue
		}
		out = append(out, buildImmediate(q, name, node, tags, fields))
	}
	return out
}

func queueTTL(ttlSeconds int) int {
	if ttlSeconds <= 0 {
		return 60
	}
	return ttlSeconds
}

// buildImmediate merges every non-node tag and every field into one payload
// alongside the metric name and node, generically -- there is no
// health-check-specific field allowlist here, so this works equally well
// for a health metric, a heartbeat, or any other Telegraf metric shape.
func buildImmediate(q QueueConfig, name, node string, tags map[string]string, fields map[string]interface{}) OutboundMessage {
	payload := map[string]interface{}{"metric": name}
	if node != "" {
		payload["node"] = node
	}
	for k, v := range tags {
		if k == "node" {
			continue
		}
		payload[k] = v
	}
	for k, v := range fields {
		payload[k] = v
	}
	return OutboundMessage{QueueName: q.Name, Node: node, TTLSeconds: queueTTL(q.TTLSeconds), Payload: payload}
}

// mergeWindow folds one matching metric into the (queue, node) window,
// copying every field present (no allowlist) so the resulting "checks" map
// carries whatever the metric actually produced.
func (a *Aggregator) mergeWindow(q QueueConfig, name, node string, tags map[string]string, fields map[string]interface{}) {
	key := windowKey{queue: q.Name, node: node}
	w, ok := a.windows[key]
	if !ok {
		w = &healthWindow{
			node:       node,
			tags:       make(map[string]string),
			checks:     make(map[string]map[string]interface{}),
			ttlSeconds: queueTTL(q.TTLSeconds),
		}
		a.windows[key] = w
	}
	for k, v := range tags {
		if k == "node" {
			continue
		}
		w.tags[k] = v
	}

	checkName := tags["check_name"]
	if checkName == "" {
		checkName = name
	}
	entry := make(map[string]interface{}, len(fields))
	for k, v := range fields {
		entry[k] = v
	}
	w.checks[checkName] = entry
}

// Flush emits one message per (queue, node) window with everything
// accumulated since the last Flush, then clears all windows. It also
// advances the stale-node cycle counter and synthesizes a "DOWN" event for
// any previously-seen node that's missed missedThreshold consecutive
// flushes (see the Aggregator doc comment).
func (a *Aggregator) Flush() []OutboundMessage {
	a.cycle++

	var msgs []OutboundMessage
	if len(a.windows) > 0 {
		keys := make([]windowKey, 0, len(a.windows))
		for k := range a.windows {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i].queue != keys[j].queue {
				return keys[i].queue < keys[j].queue
			}
			return keys[i].node < keys[j].node
		})

		for _, k := range keys {
			w := a.windows[k]
			payload := map[string]interface{}{"node": w.node, "checks": w.checks}
			for tk, tv := range w.tags {
				payload[tk] = tv
			}
			msgs = append(msgs, OutboundMessage{QueueName: k.queue, Node: w.node, TTLSeconds: w.ttlSeconds, Payload: payload})
		}
		a.windows = make(map[windowKey]*healthWindow)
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
		msgs = append(msgs, a.dispatch("node_status", node, map[string]string{"node": node}, map[string]interface{}{
			"status": "DOWN",
			"reason": fmt.Sprintf("no metrics received for %d consecutive flush windows", a.missedThreshold),
		})...)
	}

	return msgs
}
