package telesqs

import "testing"

func TestMatchRule_NameOnly(t *testing.T) {
	r := MatchRule{Metrics: []string{"gpu_health", "ib_health"}}
	if !r.Matches("gpu_health", nil, nil) {
		t.Fatal("expected match for listed metric name")
	}
	if r.Matches("nfs_health", nil, nil) {
		t.Fatal("expected no match for unlisted metric name")
	}
}

func TestMatchRule_EmptyMetricsMatchesAnyName(t *testing.T) {
	r := MatchRule{Tag: "status", Equals: "DOWN"}
	if !r.Matches("node_status", map[string]string{"status": "DOWN"}, nil) {
		t.Fatal("expected match: empty Metrics means any name")
	}
}

func TestMatchRule_TagEquals(t *testing.T) {
	r := MatchRule{Tag: "status", Equals: "FAIL"}
	if !r.Matches("gpu_health", map[string]string{"status": "FAIL"}, nil) {
		t.Fatal("expected tag match")
	}
	if r.Matches("gpu_health", map[string]string{"status": "OK"}, nil) {
		t.Fatal("expected no match for different tag value")
	}
}

func TestMatchRule_FieldEquals(t *testing.T) {
	r := MatchRule{Field: "status", Equals: "FAIL"}
	if !r.Matches("gpu_health", nil, map[string]interface{}{"status": "FAIL"}) {
		t.Fatal("expected field match")
	}
	if r.Matches("gpu_health", nil, map[string]interface{}{"status": "OK"}) {
		t.Fatal("expected no match for different field value")
	}
	if r.Matches("gpu_health", nil, nil) {
		t.Fatal("expected no match when field is absent")
	}
}

func TestMatchRule_ThresholdOperators(t *testing.T) {
	cases := []struct {
		operator string
		value    float64
		want     bool
	}{
		{">", 91, true},
		{">", 90, false},
		{">=", 90, true},
		{"<", 10, true},
		{"<", 90, false},
		{"<=", 90, true},
		{"<=", 91, false},
		{"==", 90, true},
		{"!=", 90, false},
		{"!=", 91, true},
	}
	for _, c := range cases {
		r := MatchRule{Field: "value", Operator: c.operator, Threshold: 90}
		got := r.Matches("gpu_health", nil, map[string]interface{}{"value": c.value})
		if got != c.want {
			t.Errorf("operator %q value %v: got %v want %v", c.operator, c.value, got, c.want)
		}
	}
}

func TestMatchRule_ThresholdCoercesStringAndIntFields(t *testing.T) {
	r := MatchRule{Field: "value", Operator: ">", Threshold: 50}
	if !r.Matches("gpu_health", nil, map[string]interface{}{"value": "91"}) {
		t.Fatal("expected string field to coerce to float for comparison")
	}
	if !r.Matches("gpu_health", nil, map[string]interface{}{"value": 91}) {
		t.Fatal("expected int field to coerce to float for comparison")
	}
	if r.Matches("gpu_health", nil, map[string]interface{}{"value": "not-a-number"}) {
		t.Fatal("expected no match for non-numeric field")
	}
}

func TestMatchRule_ThresholdRequiresField(t *testing.T) {
	r := MatchRule{Field: "missing", Operator: ">", Threshold: 1}
	if r.Matches("gpu_health", nil, map[string]interface{}{"value": 100}) {
		t.Fatal("expected no match when the operator's field is absent")
	}
}

func TestQueueConfig_Validate(t *testing.T) {
	t.Run("missing name", func(t *testing.T) {
		if err := (QueueConfig{URL: "https://example/queue"}).validate(); err == nil {
			t.Fatal("expected error for missing name")
		}
	})

	t.Run("missing url", func(t *testing.T) {
		if err := (QueueConfig{Name: "q"}).validate(); err == nil {
			t.Fatal("expected error for missing url")
		}
	})

	t.Run("operator without field", func(t *testing.T) {
		q := QueueConfig{Name: "q", URL: "https://example/queue", Match: MatchRule{Operator: ">", Threshold: 1}}
		if err := q.validate(); err == nil {
			t.Fatal("expected error for operator without field")
		}
	})

	t.Run("unsupported operator", func(t *testing.T) {
		q := QueueConfig{Name: "q", URL: "https://example/queue", Match: MatchRule{Field: "value", Operator: "~=", Threshold: 1}}
		if err := q.validate(); err == nil {
			t.Fatal("expected error for unsupported operator")
		}
	})

	t.Run("equals without tag or field", func(t *testing.T) {
		q := QueueConfig{Name: "q", URL: "https://example/queue", Match: MatchRule{Equals: "FAIL"}}
		if err := q.validate(); err == nil {
			t.Fatal("expected error for equals without tag/field")
		}
	})

	t.Run("valid name-based route", func(t *testing.T) {
		q := QueueConfig{Name: "q", URL: "https://example/queue", Match: MatchRule{Metrics: []string{"gpu_health"}}}
		if err := q.validate(); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("valid threshold escalation", func(t *testing.T) {
		q := QueueConfig{Name: "q", URL: "https://example/queue", Match: MatchRule{Field: "value", Operator: ">", Threshold: 90}}
		if err := q.validate(); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}
