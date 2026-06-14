# Wire Protocol

JSON text frames over a WebSocket at `/ws`. One connection serves one
document. Go types: `server/internal/protocol/messages.go`; TS types:
`web/src/net/protocol.ts`. Max inbound frame: 1 MiB.

## Identities

```jsonc
ID    = { "r": "<replica>", "c": <counter> }        // (replica, Lamport counter)
ROOT  = { "r": "", "c": 0 }                          // omitted on the wire (omitzero)

// Insert: id is both op identity and the new element's identity.
// parent omitted ⇒ ROOT (insert at head).
{ "kind": "ins", "id": ID, "parent": ID?, "value": "<one code point>" }

// Delete: id is the op identity (deduplication); target gets tombstoned.
{ "kind": "del", "id": ID, "target": ID }

SeqOp = { "seq": <n>, "op": Op }   // op + its position in the doc's dense log
```

Counters are Lamport timestamps; `(r, c)` pairs are never reused, which is
what makes every retransmission deduplicable.

## Client → server

| frame | shape | rules |
|---|---|---|
| `hello` | `{type, doc, replica, name, lastSeq}` | must be first; `doc`/`replica` match `[A-Za-z0-9_-]{1,64}`; `lastSeq` = highest seq integrated (0 = none) |
| `ops` | `{type, ops: [Op…]}` | generation order (dependencies precede dependents within the stream); resending any suffix is always safe |
| `presence` | `{type, peer: {replica, name, cursor}}` | cursor = ID of the element left of the caret (stable under concurrent edits); doubles as heartbeat (client sends ≤10s); server overwrites `peer.replica` with the connection's identity |

## Server → client

| frame | shape | meaning |
|---|---|---|
| `welcome` | `{type, seq, snapshot?, seqOps?, peers}` | first frame. Exactly one of: `snapshot` (full state — first join, or unservable `lastSeq`) or `seqOps` (backfill `(lastSeq, seq]`, possibly empty). `seq` = log position the client is at after applying it |
| `ops` | `{type, seqOps: [SeqOp…]}` | ascending seq; includes echoes of the client's own ops — **the echo is the durability ack** (emitted only after the store commit) |
| `presence` | `{type, peer, gone?}` | one peer joined/moved/left |
| `error` | `{type, msg}` | protocol violation or storage failure; connection closes after the frame flushes |

## Connection lifecycle

```
dial → hello{lastSeq} → welcome ─┬─ live: ops / presence in both directions
                                 │        (server pings; ~60s read deadline)
                                 └─ on close: reconnect with backoff+jitter,
                                    repeat hello with the updated lastSeq
```

Client obligations (implemented in `web/src/session.ts` and mirrored by the
Go test client):

1. Apply local edits to the local replica immediately; append to the resend
   buffer; send if open.
2. On own-echo `(r == myReplica)`: remove that op from the buffer; advance
   `lastSeq`.
3. On welcome-backfill: apply seqOps (idempotent), advance `lastSeq`, then
   resend the entire remaining buffer.
4. On welcome-snapshot: rebuild the replica from the snapshot; drop buffered
   ops whose effect the snapshot already contains (insert id present / target
   already tombstoned — the lost-ack case); re-apply survivors locally
   (this also advances the clock past every buffered counter); resend them.
5. Treat `seq` as monotone; the server only sends ascending seqs per
   connection.

Server guarantees:

- Seqs are dense per document (1,2,3… no gaps) — a gap in what you've seen is
  always exactly fetchable as `(applied, incoming)`.
- An op is broadcast at most once per connection *after* it is durable;
  at-least-once overall (reconnects may re-deliver; clients dedup by
  identity for free via the CRDT).
- Ops referencing elements unknown to the server (after a store catch-up
  retry) are rejected with `error` — an honest client can never trigger this,
  since it only references state it has seen.

## Read API (debug/demo)

`GET /api/docs/{doc}/text` → `{"doc","seq","text"}` — the server-side
materialized document; used by the integration tests and the partition demo
to observe convergence from outside. `GET /healthz` → `ok`.
