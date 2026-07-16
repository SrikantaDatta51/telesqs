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
		if len(cfg.Queues) == 0 {
			fmt.Fprintln(os.Stderr, "no queues configured (see TELESQS_CONFIG) and -dry-run not set; nothing to publish to")
			os.Exit(1)
		}
		client, err := telesqs.NewSQSClient(ctx, cfg.Region, cfg.Endpoint)
		if err != nil {
			fmt.Fprintf(os.Stderr, "failed to build SQS client: %v\n", err)
			os.Exit(1)
		}
		queueURLs := make(map[string]string, len(cfg.Queues))
		for _, q := range cfg.Queues {
			queueURLs[q.Name] = q.URL
		}
		publisher = telesqs.NewPublisher(client, queueURLs)
	}

	agg := telesqs.NewAggregator(cfg.Queues, cfg.StaleNodeThreshold)
	envBuilder := telesqs.NewEnvelopeBuilder(cfg.CompressionThresholdB)

	deliver := func(msgs []telesqs.OutboundMessage) {
		for _, m := range msgs {
			env, err := envBuilder.Build(m.TTLSeconds, m.Payload)
			if err != nil {
				fmt.Fprintf(os.Stderr, "[error] failed to build envelope for node %s: %v\n", m.Node, err)
				continue
			}
			if cfg.DryRun {
				out, _ := json.MarshalIndent(env, "", "  ")
				fmt.Println(string(out))
				continue
			}
			if err := publisher.PublishBatch(ctx, m.QueueName, []telesqs.Envelope{env}); err != nil {
				fmt.Fprintf(os.Stderr, "[error] publish failed for node %s on queue %s: %v\n", m.Node, m.QueueName, err)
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
