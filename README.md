# CRDT Collaborative Editor

A real-time collaborative text editor built on a **Replicated Growable Array
(RGA)** sequence CRDT, implemented twice (Go on the server, TypeScript in the
browser) with the two implementations pinned to byte-identical semantics by a
shared golden-vector test corpus.

The design goal is **provable convergence and adversarially tested** as every
replica that has seen the same set of operations is in the same state,
regardless of delivery order, duplication, disconnects, partitions, server
restarts, or which server instance a client lands on.

```
React/TS client ──ws──▶ nginx ──▶ Go server ×2 ──▶ PostgreSQL (append-only op log — truth)
RGA replica                      per-doc actors   ╲
resend buffer                    RGA replicas      Redis pub/sub (fan-out — optimization)
```

## What this demonstrates

- **A real sequence CRDT** : Lamport-timestamped identities, insert-after-
  parent integration with deterministic tie-breaks, tombstoned deletes, and a
  causal pending buffer so the transport needs *no* ordering guarantees.
  No last-write-wins, no timestamp hacks. ([docs/CRDT.md](docs/CRDT.md))
- **Offline-first sync** : edits apply locally at zero latency, buffer while
  disconnected, and replay on reconnect; the server's echo (post-commit) is
  the durability ack; at-least-once delivery everywhere, deduplicated by op
  identity. ([docs/PROTOCOL.md](docs/PROTOCOL.md))
- **A correct persistence spine** : append-only op log with dense per-document
  sequence numbers assigned under a row lock; snapshots are an optimization,
  the log is truth; `cmd/replay` audits that log-replay ≡ snapshot+tail.
- **Horizontal scaling that is actually exercised** : `docker compose up`
  runs *two* server instances behind round-robin nginx (no stickiness
  required); Redis fan-out is best-effort by design, with gap-fill from the
  store and an anti-entropy poll. ([docs/ARCHITECTURE.md](docs/ARCHITECTURE.md))
- **Tests that try to break it** : randomized chaos schedules (reorder,
  duplicate, partition), algebraic property tests (commutativity,
  idempotency, permutation-replay), full-stack WebSocket integration tests
  (offline merge, restart recovery, duplicate frames, two instances,
  malformed traffic), and the cross-language golden vectors.

## Run it

**Full stack (Postgres + Redis + 2 servers + nginx):**

```sh
docker compose up --build        # then open http://localhost:3000
```

**Local development (no Docker; in-memory store):**

```sh
make dev-server                  # terminal 1 — Go server on :8080
make dev-web                     # terminal 2 — Vite on :5173 (proxies /ws)
```

Open the page in two windows. Click **Go offline** in one, edit on both
sides, reconnect — watch the partition heal. The status bar shows connection
state, unacked-op count, and log position; the sidebar shows live peers and
cursor positions.

**Audit a document's history (Docker stack):**

```sh
docker compose exec server1 replay -doc demo
# prints the text rebuilt from ops 1..N and verifies log ≡ snapshot+tail
```

## Test it

```sh
make test           # Go (vet + race detector) and TypeScript suites
make test-postgres  # store conformance against real Postgres (needs TEST_DATABASE_URL)
make vectors        # regenerate + re-verify the cross-language golden corpus
```

Suite layout:

| Layer | Where | What it attacks |
|---|---|---|
| CRDT property/fuzz (Go) | `server/internal/crdt/convergence_test.go` | 60-seed chaos schedules, commutativity, idempotency, permutation replay, mid-stream snapshot joins |
| Golden vectors (Go ⇄ TS) | `server/internal/crdt/vectors_test.go`, `web/src/crdt/vectors.test.ts` | cross-language semantic drift (SHA-256 full-state digests) |
| Store conformance | `server/internal/store/store_test.go` | dense seqs, dedup, ranges, snapshots, concurrent appenders — same suite for memory and Postgres |
| Integration (real WebSockets) | `server/internal/hub/integration_test.go` | concurrent convergence, offline→reconnect merge, duplicate frames, two instances, restart recovery, log-replay audit, presence, protocol abuse |
| Client protocol & CRDT (TS) | `web/src/session.test.ts`, `web/src/crdt/rga.test.ts` | resend buffer, lost-ack snapshot trim, duplicate deliveries, caret patch mapping, mirrored fuzz |

## Repository layout

```
server/
  internal/crdt/      RGA: ids, ops, integration, pending buffer, snapshots + tests/vectors
  internal/protocol/  wire envelope (one JSON schema, mirrored in TS)
  internal/store/     Store interface; in-memory + Postgres (append-only log, dense seqs)
  internal/pubsub/    bus interface; in-process + Redis
  internal/hub/       per-document actor, WebSocket client handling + integration tests
  internal/server/    HTTP wiring (upgrade, read API, static)
  cmd/server/         entrypoint (env-configured)
  cmd/replay/         offline history audit tool
web/
  src/crdt/           RGA mirror (code-point based) + fuzz/vector tests
  src/net/            protocol types, reconnecting socket
  src/session.ts      client protocol state machine (+ protocol tests)
  src/ui/             React: editor (diff→ops, caret mapping), presence, status
docs/
  CRDT.md             algorithm choice, convergence argument, weaknesses & mitigations
  ARCHITECTURE.md     actors, invariants, scaling, failure matrix, persistence
  PROTOCOL.md         wire format and sync rules
```

## Design decisions (Full rationale in docs)

- **Why RGA over Yjs/Logoot/OT?** Smallest algorithm with a crisp correctness
  argument that meets every requirement; its known weaknesses (tombstones,
  per-char metadata) have representation-level mitigations that don't change
  the protocol. [CRDT.md](docs/CRDT.md#choosing-the-sequence-crdt)
- **Why a dense server sequence instead of version vectors?** Reconnect sync
  becomes one integer; gap detection becomes exact; SQL-indexable. The CRDT
  still owns merge semantics — the seq is transport/recovery machinery.
  [ARCHITECTURE.md](docs/ARCHITECTURE.md#why-a-dense-server-sequence-instead-of-version-vectors)
- **Why persist → apply → broadcast?** Server memory is always exactly the
  fold of the log prefix; snapshots are correct by construction; the client
  ack is a durability ack; crashes lose nothing acknowledged.
- **Why is the bus allowed to drop messages?** Because correctness must not
  depend on it: dense seqs + store backfill + anti-entropy poll repair any
  loss. Redis stays an optimization.
- **Why implement the CRDT twice instead of sharing WASM?** Each runtime gets
  an idiomatic, debuggable implementation, and the golden-vector corpus turns
  "two implementations" from a risk into a test asset: semantic drift fails CI.
