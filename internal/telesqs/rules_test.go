package telesqs

import "testing"

func TestParseRerouteRules(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		rules, err := parseRerouteRules("")
		if err != nil || rules != nil {
			t.Fatalf("expected nil, nil for empty input, got %+v, %v", rules, err)
		}
	})

	t.Run("valid multi-rule", func(t *testing.T) {
		rules, err := parseRerouteRules("gpu_health:status=FAIL:critical;*:status=DOWN:critical")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := []RerouteRule{
			{MetricName: "gpu_health", Key: "status", Value: "FAIL", Target: QueueCritical},
			{MetricName: "*", Key: "status", Value: "DOWN", Target: QueueCritical},
		}
		if len(rules) != len(want) {
			t.Fatalf("expected %d rules, got %d: %+v", len(want), len(rules), rules)
		}
		for i, r := range rules {
			if r != want[i] {
				t.Errorf("rule %d = %+v, want %+v", i, r, want[i])
			}
		}
	})

	t.Run("unsupported target rejected", func(t *testing.T) {
		if _, err := parseRerouteRules("gpu_health:status=FAIL:node-status"); err == nil {
			t.Fatal("expected error for unsupported target, got nil")
		}
	})

	t.Run("malformed entry rejected", func(t *testing.T) {
		if _, err := parseRerouteRules("gpu_health:status:critical"); err == nil {
			t.Fatal("expected error for missing key=value, got nil")
		}
		if _, err := parseRerouteRules("gpu_health:status=FAIL"); err == nil {
			t.Fatal("expected error for missing target segment, got nil")
		}
	})
}

func TestMatchReroute(t *testing.T) {
	rules := []RerouteRule{
		{MetricName: "gpu_health", Key: "status", Value: "FAIL", Target: QueueCritical},
		{MetricName: "*", Key: "status", Value: "DOWN", Target: QueueCritical},
	}

	t.Run("matches by tag", func(t *testing.T) {
		rule, ok := matchReroute("gpu_health", map[string]string{"status": "FAIL"}, nil, rules)
		if !ok || rule.Target != QueueCritical {
			t.Fatalf("expected match on tag, got ok=%v rule=%+v", ok, rule)
		}
	})

	t.Run("matches by field when not a tag", func(t *testing.T) {
		rule, ok := matchReroute("gpu_health", nil, map[string]interface{}{"status": "FAIL"}, rules)
		if !ok || rule.Target != QueueCritical {
			t.Fatalf("expected match on field, got ok=%v rule=%+v", ok, rule)
		}
	})

	t.Run("wildcard metric name matches any", func(t *testing.T) {
		rule, ok := matchReroute("node_status", map[string]string{"status": "DOWN"}, nil, rules)
		if !ok || rule.MetricName != "*" {
			t.Fatalf("expected wildcard match, got ok=%v rule=%+v", ok, rule)
		}
	})

	t.Run("no match on wrong value", func(t *testing.T) {
		if _, ok := matchReroute("gpu_health", map[string]string{"status": "ok"}, nil, rules); ok {
			t.Fatal("expected no match for non-FAIL status")
		}
	})

	t.Run("no match on wrong metric name", func(t *testing.T) {
		if _, ok := matchReroute("ib_health", map[string]string{"status": "FAIL"}, nil, rules); ok {
			t.Fatal("expected no match: rule is scoped to gpu_health only")
		}
	})

	t.Run("no rules configured", func(t *testing.T) {
		if _, ok := matchReroute("gpu_health", map[string]string{"status": "FAIL"}, nil, nil); ok {
			t.Fatal("expected no match with an empty ruleset")
		}
	})
}
