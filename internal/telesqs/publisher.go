package telesqs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"
)

// sqsSender is the subset of *sqs.Client this package depends on, so tests
// can substitute a fake without hitting the network.
type sqsSender interface {
	SendMessageBatch(ctx context.Context, input *sqs.SendMessageBatchInput, optFns ...func(*sqs.Options)) (*sqs.SendMessageBatchOutput, error)
}

// NewSQSClient builds a real SQS client using the SDK's default credential
// chain (env vars, shared config, instance/task role). endpoint overrides
// the default AWS endpoint when non-empty -- this is only ever set to point
// at a local SQS-compatible emulator (ElasticMQ) for integration/e2e
// testing; production traffic always leaves endpoint empty and hits real
// AWS.
func NewSQSClient(ctx context.Context, region, endpoint string) (*sqs.Client, error) {
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(region))
	if err != nil {
		return nil, err
	}
	if endpoint == "" {
		return sqs.NewFromConfig(cfg), nil
	}
	return sqs.NewFromConfig(cfg, func(o *sqs.Options) {
		o.BaseEndpoint = &endpoint
	}), nil
}

// Publisher sends batches of envelopes to their target queue, keyed by the
// queue name from YAML rather than a fixed set of code constants -- any
// queue name defined in config.yaml works here without a code change.
type Publisher struct {
	senders    map[string]sqsSender
	queueURLs  map[string]string
	maxRetries int
}

func NewPublisher(client sqsSender, queueURLs map[string]string) *Publisher {
	senders := make(map[string]sqsSender, len(queueURLs))
	for name := range queueURLs {
		senders[name] = client
	}
	return &Publisher{senders: senders, queueURLs: queueURLs, maxRetries: 5}
}

// PublishBatch sends envelopes to the named queue in groups of up to 10
// (SQS's SendMessageBatch limit), retrying transient failures with
// exponential backoff and jitter.
func (p *Publisher) PublishBatch(ctx context.Context, queueName string, envs []Envelope) error {
	sender, ok := p.senders[queueName]
	if !ok {
		return fmt.Errorf("no queue URL configured for %q", queueName)
	}
	url := p.queueURLs[queueName]

	for start := 0; start < len(envs); start += 10 {
		end := start + 10
		if end > len(envs) {
			end = len(envs)
		}
		entries := make([]types.SendMessageBatchRequestEntry, len(envs[start:end]))
		for i, e := range envs[start:end] {
			body, err := json.Marshal(e)
			if err != nil {
				return err
			}
			entries[i] = types.SendMessageBatchRequestEntry{
				Id:          aws.String(strconv.Itoa(i)),
				MessageBody: aws.String(string(body)),
			}
		}
		if err := p.sendWithRetry(ctx, sender, url, entries); err != nil {
			return err
		}
	}
	return nil
}

func (p *Publisher) sendWithRetry(ctx context.Context, sender sqsSender, url string, entries []types.SendMessageBatchRequestEntry) error {
	var lastErr error
	for attempt := 0; attempt <= p.maxRetries; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(1<<uint(attempt-1)) * 200 * time.Millisecond
			jitter := time.Duration(rand.Int63n(int64(backoff)/2 + 1))
			select {
			case <-time.After(backoff + jitter):
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		out, err := sender.SendMessageBatch(ctx, &sqs.SendMessageBatchInput{
			QueueUrl: aws.String(url),
			Entries:  entries,
		})
		if err != nil {
			lastErr = err
			if isRetryable(err) {
				logf("[error] SQS send failed (attempt %d/%d), retrying: %v", attempt+1, p.maxRetries+1, err)
				continue
			}
			return fmt.Errorf("non-retryable SQS error: %w", err)
		}

		if len(out.Failed) > 0 {
			entries = failedEntries(entries, out.Failed)
			if len(entries) == 0 {
				return nil
			}
			lastErr = fmt.Errorf("%d entries failed in batch", len(out.Failed))
			logf("[error] %d/%d entries failed (attempt %d/%d), retrying failed subset", len(out.Failed), len(entries), attempt+1, p.maxRetries+1)
			continue
		}
		return nil
	}
	return fmt.Errorf("giving up after %d attempts: %w", p.maxRetries+1, lastErr)
}

// isRetryable treats throttling/server-side/network errors as retryable and
// everything else (bad request, auth, missing queue) as permanent, matching
// the reliability behavior this adapter needs without hardcoding every AWS
// error code.
func isRetryable(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "RequestThrottled", "ThrottlingException", "ServiceUnavailable", "InternalError", "InternalFailure", "KMSThrottlingException":
			return true
		default:
			return false
		}
	}
	// Not an API error at all (timeout, connection reset, DNS) - retry.
	return true
}

func failedEntries(entries []types.SendMessageBatchRequestEntry, failed []types.BatchResultErrorEntry) []types.SendMessageBatchRequestEntry {
	failedIDs := make(map[string]bool, len(failed))
	for _, f := range failed {
		if f.Id != nil {
			failedIDs[*f.Id] = true
		}
	}
	retry := make([]types.SendMessageBatchRequestEntry, 0, len(failedIDs))
	for _, e := range entries {
		if e.Id != nil && failedIDs[*e.Id] {
			retry = append(retry, e)
		}
	}
	return retry
}
