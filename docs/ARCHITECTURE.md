# Architecture

```
┌─────────────┐     ┌─────────────┐      ┌─────────────┐
│  Browser A  │     │  Browser B  │      │  Browser C  │
│ RGA replica │     │ RGA replica │      │ RGA replica │
│ resend buf  │     │ resend buf  │      │ resend buf  │
└──────┬──────┘     └──────┬──────┘      └──────┬──────┘
       │ WebSocket (JSON frames)                │
       └────────────┬──────────┴────────────────┘
              ┌─────┴─────┐  round-robin nginx (no stickiness needed)
        ┌─────┴─────┐ ┌───┴───────┐
        │ server 1  │ │ server 2  │   one **actor goroutine per active doc**
        │ doc actors│ │ doc actors│   per instance; owns that doc's replica
        └──┬─────┬──┘ └──┬─────┬──┘
           │     │       │     │
           │   ┌─┴───────┴─┐   │      Redis pub/sub: low-latency fan-out,
           │   │   Redis   │   │      best-effort by design
           │   └───────────┘   │
        ┌──┴───────────────────┴──┐
        │        PostgreSQL       │   append-only op log (dense per-doc seqs)
        │   log + snapshots       │   + periodic snapshots — SOURCE OF TRUTH
        └─────────────────────────┘
```

## Where state lives

| State | Location | Lifetime |
|---|---|---|
| Operation log (truth) | Postgres `operations`, dense `(doc, seq)` | forever (replayable) |
| Snapshots (optimization) | Postgres `snapshots` | until compacted |
| Live replica per doc | actor goroutine memory | while doc is active |
| Client replica + resend buffer | browser memory | page session |
| Presence | actor memory + heartbeats | ephemeral (TTL) |

## The document actor

All mutation for a document on an instance flows through one goroutine's
mailbox (closure-passing actor). This eliminates locking around the CRDT by
construction and makes the consistency story stateable in two invariants:

1. **Persist → apply → broadcast.** A client batch is validated against the
   actor's replica (structure, dependency presence, duplicate elimination),
   appended to the store — which assigns each new op a dense sequence number
   under a per-document row lock — then applied to the in-memory replica,
   then broadcast. Memory is therefore always *exactly* the fold of the log
   prefix `[1, applied]`:
   - snapshots taken at `applied` are correct by construction;
   - a crash at any point loses nothing acknowledged, because the **echo a
     client treats as its ack is only emitted after the store commit**;
   - if the store append fails, memory was never touched — the client keeps
     its buffer and resends.
2. **Dense in-order application.** Ops apply in sequence order with no gaps.
   Sequence allocation is serialized per document and monotone in commit
   time, so an op's causal dependencies always carry smaller seqs — in-order
   application can never hit the CRDT's pending buffer server-side (the
   buffer still exists as defense in depth, and clients rely on it freely).

### Why a dense server sequence instead of version vectors

Reconnect sync becomes a single integer: "I have through seq N" → "here is
(N, latest]". No per-replica frontier exchange, no garbage tracking for the
vector, trivially indexable in SQL. The cost is a serialization point per
document — which text editing has anyway (a document is a single contention
domain), and which shards naturally by document. The CRDT still does all
merge semantics; the sequence is a *transport/recovery* device, not a
concurrency-control device.

## Multi-instance topology

- Any instance can host any document; instances of the same doc each run an
  actor with its own replica.
- The **bus (Redis pub/sub) is an optimization, never a dependency**. Every
  bus delivery is gap-checked against the applied prefix; missing ranges are
  fetched from the store (which is dense, so gaps are exact). A periodic
  anti-entropy poll (default 30s) bounds staleness even if the bus drops
  everything. Persisting instances publish; receiving instances apply and
  fan out locally.
- Zombie/duplicate writes across instances are settled by the store: appends
  deduplicate by op identity inside the row-lock transaction, with a
  `UNIQUE (doc, replica, counter)` index as a second line of defense. An
  instance that loses the dedup race simply doesn't broadcast — the winner's
  publication (or the poll) delivers the op with its real seq.
- Presence rides the same bus with heartbeats + TTL expiry on every node;
  it is ephemeral and needs no storage.

**Scaling bottlenecks and the path through them.** The per-document row lock
in Postgres serializes writers of one document (fine: single-document write
rates are human-bounded; batches amortize). Global throughput shards by
document id — Postgres partitioning or N databases keyed by hash(doc), and
document-affine routing at the LB if desired (correctness never requires it).
Redis pub/sub fan-out is O(instances); at large scale, swap for sharded
channels or a log bus (Kafka/NATS) — the gap-fill design already tolerates
any of them. Snapshot writes are O(doc size); they are throttled by
`SNAPSHOT_EVERY` and amenable to offloading to a follower.

## Client state machine

- Local edits apply to the local replica immediately (zero-latency typing),
  enter a **resend buffer**, and are sent when the socket is open.
- The server's echo (op + seq) is the durability ack: it trims the buffer.
- Reconnect: `hello{lastSeq}` → either a **backfill** welcome (ops after
  lastSeq — the cheap, common path) or a **snapshot** welcome (first join, or
  the server can't serve the seq). After a snapshot the buffer is trimmed
  against the snapshot itself (an op whose effect is present was persisted
  while the ack got lost), survivors are replayed locally — which also
  advances the Lamport clock past every buffered counter, preventing id
  reuse — and then resent. At-least-once + server dedup + CRDT idempotency
  make every path safe.
- Offline editing is not a mode: while disconnected, edits keep applying
  locally and accumulating in the buffer; reconnect drains them.

The UI is three decoupled layers — `crdt/` (pure data structure), `net/`
(reconnecting socket), `session.ts` (protocol state machine) — and React
components subscribe to the session; the textarea diffs DOM against replica
text to generate ops and maps the caret through remote patches (in code-point
space, so emoji don't corrupt cursor math).

## Failure matrix

| Failure | Mechanism that handles it | Test |
|---|---|---|
| Out-of-order delivery | CRDT pending buffer | `TestOutOfOrder…`, fuzz, vectors |
| Duplicate delivery (wire or bus) | identity-based idempotency + store dedup | `TestDuplicateWireDeliveryIsIdempotent` |
| Client disconnect mid-edit | resend buffer + echo-as-ack | `TestOfflineEditingThenReconnect` |
| Lost ack (server persisted, client unsure) | resend; server dedups; echo or snapshot-trim resolves | session tests (lost-ack path) |
| Network partition + concurrent edits | offline buffer merges via CRDT on heal | browser-verified + integration tests |
| Server crash/restart | log is truth; snapshot+tail reload; clients re-hello | `TestServerRestartRecovers` |
| Bus message loss | gap detection + store backfill + anti-entropy poll | two-instance test (poll = 100ms) |
| Slow consumer | bounded send queue → shed → reconnect backfills | by construction (`enqueue`) |
| Malicious/buggy frames | validation + dependency check before persist; error frame + close | `TestMalformedTrafficIsRejected` |
| Doc actor idle | retire with final snapshot flush; next join restarts from store | `Hub.Close` path, restart test |

## Persistence, replay, compaction

The log is append-only and the only truth; snapshots exist to bound recovery
time. `cmd/replay` is the offline audit: rebuild from ops 1..N, compare
digest against the snapshot+tail loading path (also asserted in
`TestLogReplayEqualsSnapshotPlusTail`). Compaction policy: ops with
`seq ≤ oldest snapshot you intend to keep` may be pruned once no client could
legitimately request a backfill below it (bounded by the same liveness
horizon that tombstone GC needs); this implementation keeps full history by
default because replayability is a stated requirement.

## Security posture (explicitly out of scope, explicitly listed)

No authentication/authorization (anyone may join any doc id), no rate
limiting, no TLS termination, and `ALLOWED_ORIGINS` defaults open for local
development. The compose stack sets a real origin allowlist; a deployment
would put authn at the upgrade request (cookie/JWT), authorize per doc, and
rate-limit ops per connection. Frame size (1 MiB) and send-queue bounds are
already enforced.
