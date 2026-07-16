package telesqs

import (
	"fmt"
	"strings"
)

// RerouteRule escalates a metric to an additional destination queue when a
// specific tag or field key equals a specific value — e.g. any health check
// reporting status=FAIL, regardless of which check produced it. A match
// does not replace the metric's normal destination; it ADDS a second,
// lightweight message to Target. This keeps the existing per-node windowed
// health-events message intact (so nothing downstream loses data) while
// still getting a fast, separate signal to whoever consumes the escalation
// queue (e.g. PagerDuty/Slack/OpsGenie via fleet-alerts-critical).
type RerouteRule struct {
	// MetricName is the exact Telegraf metric name this rule applies to, or
	// "*" to match any metric name.
	MetricName string
	Key        string
	Value      string
	Target     Queue
}

// parseRerouteRules parses the REROUTE_RULES env var: a ";"-separated list
// of "metric:key=value:target" entries, e.g.
//
//	REROUTE_RULES=*:status=FAIL:critical;*:status=DOWN:critical
//
// "*" as the metric matches any name. The only supported target in v0.1 is
// "critical" (QueueCritical) — anything else is a startup config error
// rather than a silently-ignored rule.
func parseRerouteRules(raw string) ([]RerouteRule, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}

	var rules []RerouteRule
	for _, part := range strings.Split(raw, ";") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}

		fields := strings.Split(part, ":")
		if len(fields) != 3 {
			return nil, fmt.Errorf("invalid REROUTE_RULES entry %q: want metric:key=value:target", part)
		}
		metric, kv, targetStr := strings.TrimSpace(fields[0]), fields[1], strings.TrimSpace(fields[2])

		kvParts := strings.SplitN(kv, "=", 2)
		if len(kvParts) != 2 || kvParts[0] == "" {
			return nil, fmt.Errorf("invalid REROUTE_RULES entry %q: want key=value", part)
		}

		var target Queue
		switch targetStr {
		case "critical":
			target = QueueCritical
		default:
			return nil, fmt.Errorf("invalid REROUTE_RULES entry %q: unsupported target %q (only \"critical\" is supported in v0.1)", part, targetStr)
		}

		if metric == "" {
			metric = "*"
		}
		rules = append(rules, RerouteRule{MetricName: metric, Key: kvParts[0], Value: kvParts[1], Target: target})
	}
	return rules, nil
}

// matchReroute returns the first matching rule's target queue for this
// metric. Tags are checked before fields for a given key, since routing tags
// like "status" or "check_name" are the common case, but some exec scripts
// report status as a field instead — checking both means the rule author
// doesn't need to know which.
func matchReroute(name string, tags map[string]string, fields map[string]interface{}, rules []RerouteRule) (RerouteRule, bool) {
	for _, r := range rules {
		if r.MetricName != "*" && r.MetricName != name {
			continue
		}
		v, ok := tags[r.Key]
		if !ok {
			fv, present := fields[r.Key]
			if !present {
				continue
			}
			v = fmt.Sprintf("%v", fv)
		}
		if v == r.Value {
			return r, true
		}
	}
	return RerouteRule{}, false
}
