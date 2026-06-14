.PHONY: test test-go test-web test-postgres build dev-server dev-web vectors up down clean

## Run the complete test suite (Go with race detector + TypeScript).
test: test-go test-web

test-go:
	cd server && go vet ./... && go test ./... -count=1 -race

test-web:
	cd web && npx tsc --noEmit && npx vitest run

## Run the store conformance suite against a real Postgres
## (TEST_DATABASE_URL=postgres://user:pass@host:5432/db?sslmode=disable).
test-postgres:
	cd server && TEST_DATABASE_URL="$(TEST_DATABASE_URL)" go test ./internal/store -count=1 -race -run TestPostgres -v

## Build production artifacts (server binaries + frontend bundle).
build:
	cd server && go build -o bin/server ./cmd/server && go build -o bin/replay ./cmd/replay
	cd web && npm run build

## Local development: run these in two terminals.
dev-server:
	cd server && go run ./cmd/server

dev-web:
	cd web && npm run dev

## Regenerate the cross-language golden vector corpus (then re-verify both sides).
vectors:
	cd server && UPDATE_VECTORS=1 go test ./internal/crdt -run TestGoldenVectors -count=1
	cd server && go test ./internal/crdt -run TestGoldenVectors -count=1
	cd web && npx vitest run src/crdt/vectors.test.ts

## Full stack in Docker: Postgres + Redis + two server instances + nginx.
up:
	docker compose up --build -d
	@echo "open http://localhost:3000"

down:
	docker compose down

clean:
	rm -rf server/bin web/dist
