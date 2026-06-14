// Package store persists documents as append-only operation logs plus
// periodic snapshots.
//
// Design notes
//
//   - The log is the source of truth; snapshots are a recovery/loading
//     optimization. Any document state is reproducible by replaying ops
//     1..N into an empty replica (cmd/replay does exactly that, and the
//     integration tests assert log-replay ≡ snapshot+tail).
//   - Sequence numbers are assigned by the store, per document, dense and
//     gap-free (1,2,3...). Dense seqs give replicas an exact gap-detection
//     and backfill mechanism ("send me everything after N") without version
//     vectors, at the cost of a serialization point per document — see
//     docs/ARCHITECTURE.md for why that is the right trade here.
//   - Appends deduplicate by op identity (replica, counter), so at-least-once
//     delivery from clients (resends after reconnect, zombie connections)
//     cannot double-persist an operation.
package store

import (
	"context"
	"errors"

	"github.com/yajatmishra/crdt-collab/server/internal/crdt"
	"github.com/yajatmishra/crdt-collab/server/internal/protocol"
)

var ErrNoDoc = errors.New("store: document does not exist")

type Store interface {
	// EnsureDoc creates the document if it does not exist. Idempotent.
	EnsureDoc(ctx context.Context, doc string) error

	// AppendOps atomically appends the not-yet-persisted subset of ops
	// (deduplicated by op ID) to the document's log, assigning dense
	// sequence numbers in the order given, and returns exactly that subset
	// with seqs. Duplicates are silently skipped; the returned slice is
	// empty if every op was already persisted.
	AppendOps(ctx context.Context, doc string, ops []crdt.Op) ([]protocol.SeqOp, error)

	// OpsAfter returns persisted ops with seq in (after, until], ascending.
	// until == 0 means "through the latest".
	OpsAfter(ctx context.Context, doc string, after, until uint64) ([]protocol.SeqOp, error)

	// LastSeq returns the highest assigned sequence number (0 for empty log).
	LastSeq(ctx context.Context, doc string) (uint64, error)

	// SaveSnapshot records the document state as of seq. Saving the same
	// (doc, seq) twice is a no-op: state at a given seq is deterministic, so
	// concurrent instances snapshotting the same point cannot conflict.
	SaveSnapshot(ctx context.Context, doc string, seq uint64, snap crdt.Snapshot) error

	// LatestSnapshot returns the most recent snapshot and its seq;
	// ok == false when the document has none yet.
	LatestSnapshot(ctx context.Context, doc string) (snap crdt.Snapshot, seq uint64, ok bool, err error)

	Close()
}
