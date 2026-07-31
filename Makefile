.PHONY: fmt check-fmt build test test-race vet config-check compose-up compose-down smoke

fmt:
	gofmt -w cmd internal

check-fmt:
	test -z "$$(gofmt -l cmd internal)"

build:
	mkdir -p bin
	CGO_ENABLED=0 go build -trimpath -o bin/pingwatch_exporter ./cmd/pingwatch_exporter

test:
	go test ./...

vet:
	go vet ./...

test-race:
	go test -race ./internal/...

config-check: build
	./bin/pingwatch_exporter --config.file=examples/pingwatch.yaml --config.check

compose-up:
	docker compose up --build

compose-down:
	docker compose down

smoke:
	./scripts/compose-smoke.sh
