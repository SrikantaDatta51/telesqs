SHELL := /bin/bash
GO ?= go

.PHONY: build vet test test-integration test-e2e soak docker-up docker-down clean

build:
	$(GO) build ./...

vet:
	$(GO) vet ./...

# Fast unit tests only — no network, no docker. This is what `go test ./...`
# runs by default since integration/e2e files are excluded by build tags.
test:
	$(GO) test ./...

# Requires `make docker-up` first. Exercises the real SQS wire protocol
# (SendMessageBatch/ReceiveMessage) against a local ElasticMQ instance.
test-integration:
	AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=us-east-1 \
	SQS_ENDPOINT_URL=http://localhost:9324 \
	$(GO) test -tags integration ./internal/telesqs/... -run Integration -v

# Requires `make docker-up` first. Builds the real cmd/telesqs binary and
# drives it as a subprocess end-to-end against ElasticMQ.
test-e2e:
	SQS_ENDPOINT_URL=http://localhost:9324 \
	$(GO) test -tags e2e ./test/e2e/... -v

# Opt-in sustained-load / heap-growth check (internal/telesqs/soak_test.go).
soak:
	SOAK=1 $(GO) test -run TestSoak -v ./internal/telesqs/...

docker-up:
	docker compose up -d --wait

docker-down:
	docker compose down -v

clean:
	rm -rf bin
