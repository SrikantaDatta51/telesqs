package telesqs

import (
	"encoding/json"
	"fmt"
	"strconv"
)

// MatchRule decides whether a given metric should be dispatched to a queue.
// All checks in a rule must pass for it to match:
//
//   - Metrics, if non-empty, restricts the rule to those exact metric names.
//     Empty means "any metric name".
//   - Then, at most one of these value checks applies:
//   - Tag + Equals: the metric's tags[Tag] must equal Equals exactly.
//   - Field + Equals (Operator unset): the metric's fields[Field] must
//     equal Equals exactly (compared as a string).
//   - Field + Operator + Threshold: fields[Field] is parsed as a number
//     and compared against Threshold using Operator.
//   - If none of Tag/Field/Operator is set, the rule matches on metric name
//     alone (this is plain name-based routing to a queue).
type MatchRule struct {
	Metrics []string `yaml:"metrics"`

	Tag    string `yaml:"tag"`
	Field  string `yaml:"field"`
	Equals string `yaml:"equals"`

	Operator  string  `yaml:"operator"`
	Threshold float64 `yaml:"threshold"`
}

// Matches reports whether this rule fires for the given metric name, tags,
// and fields.
func (r MatchRule) Matches(name string, tags map[string]string, fields map[string]interface{}) bool {
	if len(r.Metrics) > 0 {
		found := false
		for _, m := range r.Metrics {
			if m == name {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}

	switch {
	case r.Operator != "":
		v, ok := fields[r.Field]
		if !ok {
			return false
		}
		f, ok := toFloat(v)
		if !ok {
			return false
		}
		return compareThreshold(f, r.Operator, r.Threshold)
	case r.Tag != "":
		return tags[r.Tag] == r.Equals
	case r.Field != "":
		v, ok := fields[r.Field]
		if !ok {
			return false
		}
		return fmt.Sprintf("%v", v) == r.Equals
	default:
		return true
	}
}

// QueueConfig is one routing destination: a physical SQS queue plus the
// condition under which a metric is sent to it. The same Name/URL pair may
// appear in more than one QueueConfig entry, each with a different Match, so
// one physical queue can be reached via several independent conditions
// (e.g. both a numeric-threshold escalation and a status=DOWN escalation
// feeding the same alerts queue).
type QueueConfig struct {
	Name string `yaml:"name"`
	URL  string `yaml:"url"`

	// Window merges every metric matching this entry, per node, into one
	// message per flush interval instead of dispatching each match
	// immediately. Use this for routine per-node metrics you want batched;
	// leave it false for events that should go out the moment they match
	// (heartbeats, threshold breaches, state-change escalations).
	Window bool `yaml:"window"`

	// TTLSeconds is the envelope TTL for messages sent to this queue entry.
	// Defaults to 60 if unset or <= 0.
	TTLSeconds int `yaml:"ttl_seconds"`

	Match MatchRule `yaml:"match"`
}

func (q QueueConfig) validate() error {
	if q.Name == "" {
		return fmt.Errorf("queue entry missing required \"name\"")
	}
	if q.URL == "" {
		return fmt.Errorf("queue %q: missing required \"url\"", q.Name)
	}
	m := q.Match
	if m.Operator != "" {
		if m.Field == "" {
			return fmt.Errorf("queue %q: match.operator set without match.field", q.Name)
		}
		switch m.Operator {
		case ">", ">=", "<", "<=", "==", "!=":
		default:
			return fmt.Errorf("queue %q: unsupported match.operator %q (want one of > >= < <= == !=)", q.Name, m.Operator)
		}
	}
	if m.Equals != "" && m.Tag == "" && m.Field == "" {
		return fmt.Errorf("queue %q: match.equals set without match.tag or match.field", q.Name)
	}
	return nil
}

// toFloat coerces the handful of shapes a decoded metric field can arrive as
// (Telegraf's JSON output, plus a plain string) into a float64 for threshold
// comparisons.
func toFloat(v interface{}) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(n, 64)
		return f, err == nil
	default:
		return 0, false
	}
}

func compareThreshold(v float64, operator string, threshold float64) bool {
	switch operator {
	case ">":
		return v > threshold
	case ">=":
		return v >= threshold
	case "<":
		return v < threshold
	case "<=":
		return v <= threshold
	case "==":
		return v == threshold
	case "!=":
		return v != threshold
	default:
		return false
	}
}
