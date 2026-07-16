package telesqs

import (
	"os"
	"path/filepath"
	"testing"
)

func withConfigFile(t *testing.T, yaml string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0o644); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	t.Setenv("TELESQS_CONFIG", path)
}

func TestLoadConfig_ParsesQueuesAndDefaults(t *testing.T) {
	withConfigFile(t, `
queues:
  - name: fleet-health-events
    url: "https://example/health-events"
    window: true
    match:
      metrics: ["gpu_health"]
`)
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if len(cfg.Queues) != 1 || cfg.Queues[0].Name != "fleet-health-events" {
		t.Fatalf("unexpected queues: %+v", cfg.Queues)
	}
	if cfg.FlushInterval.Seconds() != 30 {
		t.Fatalf("expected default 30s flush interval, got %v", cfg.FlushInterval)
	}
	if cfg.CompressionThresholdB != 8*1024 {
		t.Fatalf("expected default 8KiB compression threshold, got %d", cfg.CompressionThresholdB)
	}
	if cfg.Region != "us-east-1" {
		t.Fatalf("expected default region us-east-1, got %q", cfg.Region)
	}
}

func TestLoadConfig_OverridesFromYAML(t *testing.T) {
	withConfigFile(t, `
queues:
  - name: q
    url: "https://example/q"
    match: {}
flush_interval_seconds: 45
compression_threshold_bytes: 2048
stale_node_threshold: 5
`)
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.FlushInterval.Seconds() != 45 {
		t.Fatalf("expected 45s flush interval, got %v", cfg.FlushInterval)
	}
	if cfg.CompressionThresholdB != 2048 {
		t.Fatalf("expected 2048B compression threshold, got %d", cfg.CompressionThresholdB)
	}
	if cfg.StaleNodeThreshold != 5 {
		t.Fatalf("expected stale node threshold 5, got %d", cfg.StaleNodeThreshold)
	}
}

func TestLoadConfig_InvalidQueueRejected(t *testing.T) {
	withConfigFile(t, `
queues:
  - name: q
    url: "https://example/q"
    match:
      operator: ">"
      threshold: 90
`)
	if _, err := LoadConfig(); err == nil {
		t.Fatal("expected error for match.operator set without match.field")
	}
}

func TestLoadConfig_MissingFileToleratedOnlyInDryRun(t *testing.T) {
	t.Setenv("TELESQS_CONFIG", filepath.Join(t.TempDir(), "does-not-exist.yaml"))

	if _, err := LoadConfig(); err == nil {
		t.Fatal("expected error for missing config file without DRY_RUN")
	}

	t.Setenv("DRY_RUN", "true")
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("expected missing config file to be tolerated under DRY_RUN, got: %v", err)
	}
	if len(cfg.Queues) != 0 {
		t.Fatalf("expected no queues when config file is absent, got %+v", cfg.Queues)
	}
}

// TestLoadConfig_ShippedExampleIsValid loads the repo-root config.yaml
// (the worked-example file referenced by the README) to make sure it stays
// parseable and passes validation as the schema evolves.
func TestLoadConfig_ShippedExampleIsValid(t *testing.T) {
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	path := filepath.Join(repoRoot, "config.yaml")
	if _, err := os.Stat(path); err != nil {
		t.Skipf("config.yaml not found at %s: %v", path, err)
	}
	t.Setenv("TELESQS_CONFIG", path)

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("shipped config.yaml failed to load: %v", err)
	}
	if len(cfg.Queues) == 0 {
		t.Fatal("expected the shipped example to define at least one queue")
	}
}
