// Package crdt implements a Replicated Growable Array (RGA), an operation-based
// sequence CRDT for collaborative text editing (Roh, Jeon, Kim, Lee 2011).
//
// Convergence model
//
// Every character is an immutable element with a globally unique ID. An insert
// names the ID of the element it was typed after (its "origin" / parent); a
// delete names the ID of its target and leaves a tombstone. Because operations
// reference stable identities instead of indices, they commute: any two
// replicas that apply the same *set* of operations — in any order, with any
// duplication — reach byte-identical state.
//
// The implementation guarantees, and the test suite adversarially checks:
//
//   - Commutativity: apply order does not affect the result (convergence).
//   - Idempotency:   re-applying any operation is a no-op.
//   - Causal safety: an op that references a not-yet-seen element is buffered
//     and applied when the element arrives, so the transport layer needs no
//     ordering guarantees whatsoever.
package crdt

// ID uniquely identifies an operation and, for inserts, the element it
// creates. Counter is a Lamport timestamp: each replica's counter is strictly
// greater than the counter of every operation it had observed when the op was
// generated. That property (enforced by RGA.observe) is what makes the RGA
// integration rule correct — see rga.go.
type ID struct {
	Replica string `json:"r"`
	Counter uint64 `json:"c"`
}

// RootID is the sentinel parent for inserts at the head of the document.
// It is the zero value so that an omitted parent in JSON decodes to it.
var RootID = ID{}

// IsRoot reports whether id is the head sentinel.
func (a ID) IsRoot() bool { return a == RootID }

// Less is the total order used to break ties between concurrent inserts at
// the same position: first by Lamport counter, then by replica ID. It is a
// strict total order on distinct IDs, which makes integration deterministic.
func (a ID) Less(b ID) bool {
	if a.Counter != b.Counter {
		return a.Counter < b.Counter
	}
	return a.Replica < b.Replica
}
