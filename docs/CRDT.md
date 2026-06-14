# CRDT Design

This document explains what CRDT this system uses, why, how it converges, and
what its known weaknesses are. The implementation lives twice — Go
([server/internal/crdt](../server/internal/crdt)) and TypeScript
([web/src/crdt](../web/src/crdt)) — pinned to identical semantics by a shared
golden-vector corpus (see [Testing](#how-the-tests-try-to-break-it)).

## Why a CRDT at all (vs. Operational Transformation)

Two families of algorithms solve concurrent text editing:

- **OT** transforms incoming operations against concurrent ones so index-based
  ops stay meaningful. It requires either a central server that serializes and
  transforms everything (Google Docs) or transformation functions proven
  correct for all interleavings — historically a graveyard of subtle bugs
  (the TP2 puzzle). Offline editing and peer-to-peer sync fight the model.
- **CRDTs** give operations *intrinsic* meaning — they reference stable
  identities rather than indices — so they commute by construction. Any
  replica that has applied the same *set* of operations is in the same state,
  no matter the order, duplication, or grouping of delivery.

This project's goals (offline-first, partition tolerance, no central
transformation, no locking) are exactly the CRDT value proposition. The server
here is a sequencer/persister/relay, not a semantic authority.

## Choosing the sequence CRDT

| Design | Identity scheme | Strengths | Weaknesses |
|---|---|---|---|
| **WOOT** (2006) | unique chars + before/after constraints | first correct design | O(n²)-ish integration, tombstones forever, impractical |
| **Logoot / LSEQ** (2009/13) | dense position identifiers (paths in a tree) | no tombstones; ids are totally ordered | identifiers grow unboundedly under adversarial insert patterns; interleaving anomalies; identifier allocation strategy is a heuristic |
| **RGA** (2011) | (replica, Lamport counter) + insert-after-parent | simple, proven, O(1) amortized integration for realistic editing, runs stay contiguous | tombstones until GC; O(n) index→element without an index structure |
| **YATA / Yjs** (2016) | like RGA + double-linked origins | production-proven, run-length-compressed items | considerably more intricate integration rule |
| **Fugue** (2023) | tree of left/right children | provably maximally non-interleaving | newest, more complex; tombstones still needed |

**Decision: RGA.** It is the smallest algorithm with a crisp correctness
argument that meets every requirement (convergence under reordering,
duplication, offline merge). Its two real weaknesses — tombstone accumulation
and per-character overhead — have well-understood engineering mitigations
(below) that don't change the algorithm, only the representation. For a
system whose first requirement is *demonstrable correctness*, the simplest
provable algorithm is the right risk profile; YATA's run-compression is a
representation optimization of fundamentally the same idea, adoptable later
without a protocol change.

## The data model

Every character is an immutable **element**:

```
Element = { id: (replica, counter), parent: id, value: code point, deleted: bool }
```

Two operations exist:

- `ins(id, parent, value)` — insert a new element *after* `parent` (the
  element the user typed behind; the root sentinel for position 0).
- `del(id, target)` — set `target.deleted = true` (a **tombstone**; the
  element stays as an anchor for concurrent inserts).

`counter` is a **Lamport timestamp**: every replica tracks
`clock = max(counter of every op it has observed)` and mints new ids as
`clock + 1`. Two invariants follow, and both are load-bearing:

1. **Uniqueness** — a replica never reuses a counter, so `(replica, counter)`
   is globally unique. (Clients additionally use a fresh random replica id per
   session, so even total loss of local state cannot cause reuse.)
2. **Causal dominance** — an op's counter exceeds the counter of *every
   element in the generating replica's state*, in particular its parent's.

## The integration rule and why it converges

To integrate `ins(id, parent, value)`:

```
start at parent
while next element exists and next.id > id:   # (counter, replica) order
    skip it
insert before the element that stopped the scan
```

Sketch of the convergence argument (the property tests hammer this; the
argument explains *why* they pass):

- **Siblings order deterministically.** Elements inserted after the same
  parent end up ordered by descending id. Both replicas comparing the same two
  sibling ids make the same decision — there is no "arrival order" input.
- **Subtrees travel as blocks.** If `x.id > id` and `x` heads a causal subtree
  (elements transitively inserted after `x`), every descendant `d` has
  `d.counter > x.counter ≥ id.counter` by causal dominance, so the scan skips
  the *entire* subtree, never landing inside a rival's run. This is also what
  makes concurrent runs typed left-to-right come out contiguous
  (`"1111"`/`"2222"` merge as blocks, never `"12121212"`).
- **The scan never overshoots.** Anything beyond the parent's sibling region
  has a smaller id than the parent itself (older siblings of ancestors), and
  the new op's id exceeds its parent's by causal dominance — so the scan stops
  before leaving the legal region.

Deletes trivially commute: tombstoning is a monotone single bit.

### Algebraic properties

For an op-based CRDT the requirements are: concurrent operations **commute**,
and application is **idempotent** (the state-based formulation phrases the
same thing as a join-semilattice merge that is commutative, *associative*,
and idempotent — associativity has no separate content in the op-based view,
where application is a left fold and grouping is fixed).

- *Commutativity* — `TestPairwiseCommutativity` applies concurrent op pairs in
  both orders from randomized reachable states and requires byte-identical
  state digests.
- *Idempotency* — duplicates are no-ops by identity: an insert whose id is
  already present and a delete whose target is already tombstoned do nothing.
  `TestIdempotency` and every fuzz schedule (15% duplicated deliveries)
  exercise this.
- *Order-independence overall* — `TestFullHistoryReplayInAnyOrder` rebuilds
  replicas from random permutations of complete histories with injected
  duplicates: final state is a pure function of the op *set*.

### Causal delivery is handled inside the CRDT

`ins` needs its parent; `del` needs its target. Rather than demanding causal
delivery from the transport, ops referencing unknown elements are **buffered
in a pending table keyed by the missing id** and drained (iteratively, no
recursion) the moment the dependency integrates. Consequences:

- The transport needs *no* ordering guarantee at all. TCP gives us per-
  connection order in practice, but correctness survives arbitrary reorder —
  tested by delivering random inbox elements in random order.
- Reconnect/backfill logic can over-deliver freely; idempotency absorbs it.

## Known weaknesses, honestly, with mitigations

**Tombstone accumulation.** Deleted elements persist as anchors. A document
with 1M deletes carries 1M tombstones in memory and in snapshots.
*Mitigation path:* tombstones may be physically removed once their delete is
**causally stable** — known to have been seen by every replica that could
still reference the element. That requires tracking per-replica version
vectors server-side and defining a liveness horizon for offline clients
(e.g. "clients silent for >30 days must do a fresh snapshot join, not an
incremental merge"). This is a bounded, well-understood extension; it is
deliberately not implemented here because it trades the unconditional
"any replica can merge after any partition" guarantee for memory — the right
default for this system is correctness, with GC as an opt-in policy.

**Per-character metadata.** ~40–60 bytes per code point in memory and on the
wire. *Mitigation path:* run-length blocks (Yjs "items"): consecutive
characters typed by one replica share one id range `(replica, c..c+n)` and
split only when an insert lands inside the run. Pure representation change —
the protocol's op identities remain compatible.

**O(n) position lookups.** Local edits address visible indices; the linked
arena resolves index→element in O(n). For realistic documents (10⁵ chars) a
walk is tens of microseconds and *remote* sequential typing integrates in
O(1) (parent lookup + empty scan), so this is not the bottleneck the
complexity class suggests. *Mitigation path:* an order-statistic tree (or
skip list) over visible elements gives O(log n) index↔element both ways;
the arena design isolates this swap behind `visibleNode`/`visiblePosOf`.

**Interleaving anomaly (backward typing).** Classic RGA can interleave runs
when users type *right-to-left* (prepending: each new char's parent is the
document head, so rival prefixes tie-break char by char). Forward typing —
the overwhelmingly common case — cannot interleave (subtree-block argument
above). Fugue eliminates the anomaly entirely; adopting it would be a CRDT
swap behind the same op schema.

## How the tests try to break it

- **Chaos fuzz** (`TestConvergenceUnderChaos`, 60 seeds × ~400–800 steps ×
  3–5 replicas): interleaved local edits and deliveries, random delivery
  *positions* (full reorder), 15% duplication, long partitions, final drain,
  then byte-identical digest required across replicas — plus a second pass
  re-delivering random history samples on top of the converged state.
- **Pairwise commutativity** and **full-history permutation replay** (above).
- **Snapshot mid-stream** (`TestSnapshotMidStream`): a replica restored from
  another's snapshot keeps converging on subsequent traffic.
- **Golden vectors** (`testdata/convergence_vectors.json`): 12 simulated
  histories (56–112 ops), each with 4 adversarial delivery orders and the
  expected text + SHA-256 state digest. Generated by Go, replayed by both Go
  and TypeScript. A one-character divergence in tie-breaking, tombstoning, or
  pending-buffer behavior between the two implementations fails CI.
- The state digest covers *full* state — element order, ids, values,
  tombstones — not just visible text, so "same text, different structure"
  bugs (which would diverge later) are caught immediately.
- The mirrored TypeScript suite repeats the unit and fuzz coverage on the
  client implementation (`web/src/crdt/rga.test.ts`).
