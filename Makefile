DATABASE_URL ?= postgres://crucible:crucible@127.0.0.1:5433/crucible?sslmode=disable

.PHONY: db-up db-down lint test test-integration build-worker

db-up:
	docker compose up -d --wait postgres

db-down:
	docker compose down -v

lint:
	golangci-lint run ./...

test:
	go test -race -count=1 ./...

test-integration:
	DATABASE_URL="$(DATABASE_URL)" go test -v -race -count=1 ./...

build-worker:
	go build -o bin/crucible-worker ./cmd/worker
