SHELL := /bin/sh
.PHONY: fmt fmt-check vet test race build check run tidy
fmt:
	gofmt -w cmd internal tools
fmt-check:
	@test -z "$$(gofmt -l cmd internal tools)" || { gofmt -l cmd internal tools; exit 1; }
vet:
	go vet ./...
test:
	go test -count=1 ./...
race:
	go test -race -count=1 ./...
build:
	mkdir -p bin
	CGO_ENABLED=0 go build -trimpath -o bin/eventworks ./cmd/eventworks
check: fmt-check vet test build
run:
	go run ./cmd/eventworks
tidy:
	go mod tidy
