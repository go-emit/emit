.PHONY: test bench vet tidy help

## test: Run tests with the race detector (recommended before every commit)
test:
	go test -race -count=1 -timeout=2m ./...

## bench: Run benchmarks and print memory allocations
bench:
	go test -bench=. -benchmem -count=3 -timeout=5m ./...

## vet: Run go vet
vet:
	go vet ./...

## tidy: Tidy and verify module dependencies
tidy:
	go mod tidy
	go mod verify

## help: Print this help message
help:
	@grep -E '^## ' $(MAKEFILE_LIST) | sed 's/## //'

.DEFAULT_GOAL := test
