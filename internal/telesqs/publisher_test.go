package telesqs

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"
)

// fakeSender records every SendMessageBatch call and answers according to
// a per-call function, so tests can simulate throttling, partial batch
// failures, and permanent errors without touching the network.
type fakeSender struct {
	calls   int
	respond func(call int, input *sqs.SendMessageBatchInput) (*sqs.SendMessageBatchOutput, error)
}

func (f *fakeSender) SendMessageBatch(_ context.Context, input *sqs.SendMessageBatchInput, _ ...func(*sqs.Options)) (*sqs.SendMessageBatchOutput, error) {
	f.calls++
	return f.respond(f.calls, input)
}

type throttleErr struct{}

func (throttleErr) Error() string                 { return "throttled" }
func (throttleErr) ErrorCode() string              { return "ThrottlingException" }
func (throttleErr) ErrorMessage() string           { return "slow down" }
func (throttleErr) ErrorFault() smithy.ErrorFault  { return smithy.FaultServer }

type permanentErr struct{}

func (permanentErr) Error() string                { return "access denied" }
func (permanentErr) ErrorCode() string             { return "AccessDenied" }
func (permanentErr) ErrorMessage() string          { return "nope" }
func (permanentErr) ErrorFault() smithy.ErrorFault { return smithy.FaultClient }

const testQueueName = "fleet-node-status"

func testEnvelopes(n int) []Envelope {
	b := NewEnvelopeBuilder(8 * 1024)
	envs := make([]Envelope, n)
	for i := range envs {
		e, _ := b.Build(60, map[string]interface{}{"i": i})
		envs[i] = e
	}
	return envs
}

func TestPublisher_RetriesThenSucceeds(t *testing.T) {
	fake := &fakeSender{respond: func(call int, _ *sqs.SendMessageBatchInput) (*sqs.SendMessageBatchOutput, error) {
		if call == 1 {
			return nil, throttleErr{}
		}
		return &sqs.SendMessageBatchOutput{}, nil
	}}
	p := &Publisher{
		senders:    map[string]sqsSender{testQueueName: fake},
		queueURLs:  map[string]string{testQueueName: "https://example/queue"},
		maxRetries: 3,
	}
	if err := p.PublishBatch(context.Background(), testQueueName, testEnvelopes(1)); err != nil {
		t.Fatalf("expected success after retry, got error: %v", err)
	}
	if fake.calls != 2 {
		t.Fatalf("expected exactly 2 calls (1 throttled + 1 success), got %d", fake.calls)
	}
}

func TestPublisher_PermanentErrorDoesNotRetry(t *testing.T) {
	fake := &fakeSender{respond: func(_ int, _ *sqs.SendMessageBatchInput) (*sqs.SendMessageBatchOutput, error) {
		return nil, permanentErr{}
	}}
	p := &Publisher{
		senders:    map[string]sqsSender{testQueueName: fake},
		queueURLs:  map[string]string{testQueueName: "https://example/queue"},
		maxRetries: 5,
	}
	err := p.PublishBatch(context.Background(), testQueueName, testEnvelopes(1))
	if err == nil {
		t.Fatalf("expected permanent error to be returned")
	}
	if fake.calls != 1 {
		t.Fatalf("expected exactly 1 call (no retry on permanent error), got %d", fake.calls)
	}
}

func TestPublisher_GivesUpAfterMaxRetries(t *testing.T) {
	fake := &fakeSender{respond: func(_ int, _ *sqs.SendMessageBatchInput) (*sqs.SendMessageBatchOutput, error) {
		return nil, throttleErr{}
	}}
	p := &Publisher{
		senders:    map[string]sqsSender{testQueueName: fake},
		queueURLs:  map[string]string{testQueueName: "https://example/queue"},
		maxRetries: 2,
	}
	err := p.PublishBatch(context.Background(), testQueueName, testEnvelopes(1))
	if err == nil {
		t.Fatalf("expected error after exhausting retries")
	}
	if fake.calls != 3 { // initial attempt + 2 retries
		t.Fatalf("expected 3 calls (initial + 2 retries), got %d", fake.calls)
	}
}

func TestPublisher_BatchesOverTenEntries(t *testing.T) {
	fake := &fakeSender{respond: func(_ int, input *sqs.SendMessageBatchInput) (*sqs.SendMessageBatchOutput, error) {
		if len(input.Entries) > 10 {
			t.Errorf("batch exceeded SQS's 10-entry limit: got %d", len(input.Entries))
		}
		return &sqs.SendMessageBatchOutput{}, nil
	}}
	p := &Publisher{
		senders:    map[string]sqsSender{testQueueName: fake},
		queueURLs:  map[string]string{testQueueName: "https://example/queue"},
		maxRetries: 1,
	}
	if err := p.PublishBatch(context.Background(), testQueueName, testEnvelopes(25)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if fake.calls != 3 { // 25 entries -> batches of 10, 10, 5
		t.Fatalf("expected 3 batch calls for 25 entries, got %d", fake.calls)
	}
}

func TestPublisher_PartialBatchFailureRetriesOnlyFailed(t *testing.T) {
	fake := &fakeSender{respond: func(call int, input *sqs.SendMessageBatchInput) (*sqs.SendMessageBatchOutput, error) {
		if call == 1 {
			// Fail the second entry only.
			return &sqs.SendMessageBatchOutput{
				Failed: []types.BatchResultErrorEntry{{Id: aws.String("1"), Code: aws.String("InternalError")}},
			}, nil
		}
		if len(input.Entries) != 1 {
			t.Errorf("expected retry to contain only the 1 failed entry, got %d", len(input.Entries))
		}
		return &sqs.SendMessageBatchOutput{}, nil
	}}
	p := &Publisher{
		senders:    map[string]sqsSender{testQueueName: fake},
		queueURLs:  map[string]string{testQueueName: "https://example/queue"},
		maxRetries: 2,
	}
	if err := p.PublishBatch(context.Background(), testQueueName, testEnvelopes(2)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if fake.calls != 2 {
		t.Fatalf("expected 2 calls (1 partial failure + 1 retry of failed entry), got %d", fake.calls)
	}
}
