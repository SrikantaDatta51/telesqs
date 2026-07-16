package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	dryRun := flag.Bool("dry-run", false, "print built envelopes to stdout instead of publishing to SQS")
	flag.Parse()

	cfg, err := LoadConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		os.Exit(1)
	}
	logLevel = cfg.LogLevel
	if *dryRun {
		cfg.DryRun = true
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var publisher *Publisher
	if !cfg.DryRun {
		if len(cfg.QueueURLs) == 0 {
			fmt.Fprintln(os.Stderr, "no SQS_*_QUEUE_URL configured and -dry-run not set; nothing to publish to")
			os.Exit(1)
		}
		client, err := NewSQSClient(ctx, cfg.Region)
		if err != nil {
			fmt.Fprintf(os.Stderr, "failed to build SQS client: %v\n", err)
			os.Exit(1)
		}
		publisher = NewPublisher(client, cfg.QueueURLs)
	}

	agg := NewAggregator()
	envBuilder := NewEnvelopeBuilder(cfg.CompressionThresholdB)

	deliver := func(msgs []outboundMessage) {
		for _, m := range msgs {
			env, err := envBuilder.Build(m.Queue, m.Payload)
			if err != nil {
				logf("[error] failed to build envelope for node %s: %v", m.Node, err)
				continue
			}
			if cfg.DryRun {
				out, _ := json.MarshalIndent(env, "", "  ")
				fmt.Println(string(out))
				continue
			}
			if err := publisher.PublishBatch(ctx, m.Queue, []Envelope{env}); err != nil {
				logf("[error] publish failed for node %s on queue %v: %v", m.Node, m.Queue, err)
			}
		}
	}

	metrics := decodeMetrics(os.Stdin)
	ticker := time.NewTicker(cfg.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case m, ok := <-metrics:
			if !ok {
				deliver(agg.Flush())
				return
			}
			deliver(agg.Ingest(m))
		case <-ticker.C:
			deliver(agg.Flush())
		case <-ctx.Done():
			deliver(agg.Flush())
			return
		}
	}
}
