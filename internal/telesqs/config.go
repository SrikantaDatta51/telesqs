package telesqs

import (
	"fmt"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config holds everything main.go needs to wire up the adapter. Only
// deployment-environment concerns are read from environment variables;
// everything about *what gets routed where* lives in the YAML file loaded
// from TELESQS_CONFIG.
type Config struct {
	Region   string
	Endpoint string

	Queues []QueueConfig

	FlushInterval         time.Duration
	CompressionThresholdB int
	LogLevel              string
	DryRun                bool
	StaleNodeThreshold    int
}

// fileConfig is the on-disk YAML shape. Example:
//
//	queues:
//	  - name: fleet-health-events
//	    url: https://sqs.us-east-1.amazonaws.com/123456789012/fleet-health-events
//	    window: true
//	    ttl_seconds: 120
//	    match:
//	      metrics: [gpu_health, ib_health]
//
//	  - name: fleet-alerts-critical
//	    url: https://sqs.us-east-1.amazonaws.com/123456789012/fleet-alerts-critical
//	    ttl_seconds: 30
//	    match:
//	      metrics: [gpu_health]
//	      field: value
//	      operator: ">"
//	      threshold: 90
type fileConfig struct {
	Queues             []QueueConfig `yaml:"queues"`
	FlushIntervalSecs  int           `yaml:"flush_interval_seconds"`
	CompressionBytes   int           `yaml:"compression_threshold_bytes"`
	StaleNodeThreshold int           `yaml:"stale_node_threshold"`
}

// LoadConfig reads deployment settings from the environment and routing
// configuration from the YAML file at TELESQS_CONFIG (default
// "config.yaml"). It does not validate AWS credentials -- that's left to the
// SDK's default credential chain, which fails at first SQS call with a clear
// error if misconfigured.
func LoadConfig() (Config, error) {
	cfg := Config{
		Region:                envOr("AWS_DEFAULT_REGION", "us-east-1"),
		Endpoint:              os.Getenv("SQS_ENDPOINT_URL"),
		FlushInterval:         30 * time.Second,
		CompressionThresholdB: 8 * 1024,
		LogLevel:              envOr("LOG_LEVEL", "info"),
	}

	if v := os.Getenv("DRY_RUN"); v != "" {
		cfg.DryRun = strings.EqualFold(v, "true") || v == "1"
	}

	path := envOr("TELESQS_CONFIG", "config.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) && cfg.DryRun {
			// A missing config file is only tolerable in -dry-run smoke
			// testing, where there's nowhere to publish to anyway.
			return cfg, nil
		}
		return cfg, fmt.Errorf("reading %s: %w", path, err)
	}

	var fc fileConfig
	if err := yaml.Unmarshal(raw, &fc); err != nil {
		return cfg, fmt.Errorf("parsing %s: %w", path, err)
	}

	for _, q := range fc.Queues {
		if err := q.validate(); err != nil {
			return cfg, fmt.Errorf("%s: %w", path, err)
		}
	}
	cfg.Queues = fc.Queues

	if fc.FlushIntervalSecs > 0 {
		cfg.FlushInterval = time.Duration(fc.FlushIntervalSecs) * time.Second
	}
	if fc.CompressionBytes > 0 {
		cfg.CompressionThresholdB = fc.CompressionBytes
	}
	cfg.StaleNodeThreshold = fc.StaleNodeThreshold

	return cfg, nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
