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

	"github.com/SrikantaDatta51/telesqs/internal/telesqs"
)

func main() {
	dryRun := flag.Bool("dry-run", false, "print built envelopes to stdout instead of publishing to SQS")
	flag.Parse()

	cfg, err := telesqs.LoadConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		os.Exit(1)
	}
	telesqs.SetLogLevel(cfg.LogLevel)
	if *dryRun {
		cfg.DryRun = true
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var publisher *telesqs.Publisher
	if !cfg.DryRun {
		if len(cfg.QueueURLs) == 0 {
			fmt.Fprintln(os.Stderr, "no SQS_*_QUEUE_URL configured and -dry-run not set; nothing to publish to")
			os.Exit(1)
		}
		client, err := telesqs.NewSQSClient(ctx, cfg.Region, cfg.Endpoint)
		if err != nil {
			fmt.Fprintf(os.Stderr, "failed to build SQS client: %v\n", err)
			os.Exit(1)
		}
		publisher = telesqs.NewPublisher(client, cfg.QueueURLs)
	}

	_, criticalConfigured := cfg.QueueURLs[telesqs.QueueCritical]
	agg := telesqs.NewAggregator(cfg.RerouteRules, criticalConfigured, cfg.StaleNodeThreshold)
	envBuilder := telesqs.NewEnvelopeBuilder(cfg.CompressionThresholdB)

	deliver := func(msgs []telesqs.OutboundMessage) {
		for _, m := range msgs {
			env, err := envBuilder.Build(m.Queue, m.Payload)
			if err != nil {
				fmt.Fprintf(os.Stderr, "[error] failed to build envelope for node %s: %v\n", m.Node, err)
				continue
			}
			if cfg.DryRun {
				out, _ := json.MarshalIndent(env, "", "  ")
				fmt.Println(string(out))
				continue
			}
			if err := publisher.PublishBatch(ctx, m.Queue, []telesqs.Envelope{env}); err != nil {
				fmt.Fprintf(os.Stderr, "[error] publish failed for node %s on queue %v: %v\n", m.Node, m.Queue, err)
			}
		}
	}

	metrics := telesqs.DecodeMetrics(os.Stdin)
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
