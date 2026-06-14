package crdt

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"strings"
)

// ApplyResult reports what an Apply call did. All three outcomes are normal
// under at-least-once, unordered delivery.
type ApplyResult int

const (
	// Applied: the op changed local state.
	Applied ApplyResult = iota
	// Duplicate: the op's effect was already present (idempotent no-op).
	Duplicate
	// Deferred: the op references an element this replica has not seen yet;
	// it is buffered and will be applied automatically when the dependency
	// arrives. This is what makes the CRDT tolerant of arbitrary reordering.
	Deferred
)

func (r ApplyResult) String() string {
	switch r {
	case Applied:
		return "applied"
	case Duplicate:
		return "duplicate"
	case Deferred:
		return "deferred"
	}
	return "unknown"
}

const none = int32(-1)

// node is one element of the sequence. Elements are never removed or
// reordered after integration; deletion only sets the tombstone flag. The
// arena index is therefore a stable handle for the element's identity, and
// `next` links express document order.
type node struct {
	id      ID
	parent  ID
	value   rune
	deleted bool
	next    int32 // arena index of the next element in document order; none = end
}

// RGA is a single replica of the document. It is not safe for concurrent use;
// callers (the server's per-document actor, the client's session) serialize
// access, which is also how each replica gets a coherent view of its state.
type RGA struct {
	replica string
	clock   uint64 // Lamport clock: max counter of every op ever observed

	// Arena-allocated linked list. nodes[0] is the head sentinel (RootID).
	// An arena keeps integration allocation-free in the common case and the
	// memory layout compact; document order is the `next` chain.
	nodes []node
	index map[ID]int32 // element ID -> arena index (RootID -> 0)

	// pending holds ops whose dependency (insert parent / delete target) has
	// not arrived. Keyed by the missing ID; drained when it is integrated.
	pending  map[ID][]Op
	npending int

	visible int // count of non-tombstoned elements
}

// New creates an empty replica. The replica string must be globally unique
// among writers (clients use a fresh random ID per session, which also makes
// counter reuse after partial state loss impossible).
func New(replica string) *RGA {
	r := &RGA{
		replica: replica,
		index:   make(map[ID]int32),
		pending: make(map[ID][]Op),
	}
	r.nodes = append(r.nodes, node{id: RootID, next: none})
	r.index[RootID] = 0
	return r
}

func (r *RGA) Replica() string    { return r.replica }
func (r *RGA) Clock() uint64      { return r.clock }
func (r *RGA) Len() int           { return r.visible }
func (r *RGA) PendingCount() int  { return r.npending }
func (r *RGA) Contains(id ID) bool {
	_, ok := r.index[id]
	return ok && !id.IsRoot()
}

// Tombstoned reports whether id exists and has been deleted.
func (r *RGA) Tombstoned(id ID) bool {
	i, ok := r.index[id]
	return ok && !id.IsRoot() && r.nodes[i].deleted
}

// observe advances the Lamport clock past every op counter seen, applied or
// not. Invariant: r.clock >= counter of every op ever passed to Apply, so IDs
// generated locally are (a) unique and (b) greater than any element already
// in local state — the precondition for the integration rule below.
func (r *RGA) observe(c uint64) {
	if c > r.clock {
		r.clock = c
	}
}

// Apply integrates a (possibly remote, possibly duplicated, possibly
// out-of-order) operation. It is the only mutation entry point; LocalInsert
// and LocalDelete generate ops and route them through here so local and
// remote application share one code path.
func (r *RGA) Apply(op Op) (ApplyResult, error) {
	if err := op.Validate(); err != nil {
		return Duplicate, err
	}
	r.observe(op.ID.Counter)
	res := r.applyOne(op)
	if res == Applied && op.Kind == OpInsert {
		r.drainFrom(op.ID)
	}
	return res, nil
}

// applyOne integrates a single validated op without draining dependents.
func (r *RGA) applyOne(op Op) ApplyResult {
	switch op.Kind {
	case OpInsert:
		return r.applyInsert(op)
	default:
		return r.applyDelete(op)
	}
}

// applyInsert places the new element using the RGA integration rule:
//
//	start at the parent; skip every element whose ID is greater than the new
//	op's ID; insert in front of the first smaller one.
//
// Why this converges: siblings under one parent end up ordered by descending
// ID. The Lamport invariant (child counter > parent counter, new op counter >
// every counter in the generator's state) means each element greater than the
// new ID heads a contiguous run — itself plus its causal descendants — all of
// which also have greater IDs. Skipping while id > op.ID therefore skips
// whole rival subtrees atomically and lands in the same spot on every
// replica, regardless of arrival order. The fuzz suite hammers exactly this.
func (r *RGA) applyInsert(op Op) ApplyResult {
	if _, ok := r.index[op.ID]; ok {
		return Duplicate
	}
	pi, ok := r.index[op.Parent]
	if !ok {
		r.deferOn(op.Parent, op)
		return Deferred
	}
	prev := pi
	for cur := r.nodes[prev].next; cur != none && op.ID.Less(r.nodes[cur].id); cur = r.nodes[prev].next {
		prev = cur
	}
	ni := int32(len(r.nodes))
	r.nodes = append(r.nodes, node{
		id:     op.ID,
		parent: op.Parent,
		value:  op.rune(),
		next:   r.nodes[prev].next,
	})
	r.nodes[prev].next = ni
	r.index[op.ID] = ni
	r.visible++
	return Applied
}

func (r *RGA) applyDelete(op Op) ApplyResult {
	ti, ok := r.index[op.Target]
	if !ok || op.Target.IsRoot() {
		if op.Target.IsRoot() { // Validate already rejects this; defensive
			return Duplicate
		}
		r.deferOn(op.Target, op)
		return Deferred
	}
	if r.nodes[ti].deleted {
		return Duplicate
	}
	r.nodes[ti].deleted = true
	r.visible--
	return Applied
}

func (r *RGA) deferOn(missing ID, op Op) {
	r.pending[missing] = append(r.pending[missing], op)
	r.npending++
}

// drainFrom applies buffered ops whose dependency just arrived. Iterative
// worklist rather than recursion: a long causal chain delivered in reverse
// would otherwise recurse once per element.
func (r *RGA) drainFrom(id ID) {
	work := []ID{id}
	for len(work) > 0 {
		cur := work[len(work)-1]
		work = work[:len(work)-1]
		ops := r.pending[cur]
		if ops == nil {
			continue
		}
		delete(r.pending, cur)
		r.npending -= len(ops)
		for _, op := range ops {
			if r.applyOne(op) == Applied && op.Kind == OpInsert {
				work = append(work, op.ID)
			}
		}
	}
}

// LocalInsert creates, applies, and returns the op for typing ch at visible
// position pos (0 = start of document, Len() = end). The parent is the
// element currently at pos-1; ties with concurrent inserts at the same spot
// are resolved by the integration rule identically on every replica.
func (r *RGA) LocalInsert(pos int, ch rune) Op {
	if pos < 0 || pos > r.visible {
		panic("crdt: LocalInsert position out of range")
	}
	parent := RootID
	if pos > 0 {
		parent = r.nodes[r.visibleNode(pos-1)].id
	}
	r.clock++
	op := Op{
		Kind:   OpInsert,
		ID:     ID{Replica: r.replica, Counter: r.clock},
		Parent: parent,
		Value:  string(ch),
	}
	if res, err := r.Apply(op); err != nil || res != Applied {
		panic("crdt: local insert failed to apply: " + res.String())
	}
	return op
}

// LocalDelete creates, applies, and returns the op deleting the visible
// element at pos.
func (r *RGA) LocalDelete(pos int) Op {
	if pos < 0 || pos >= r.visible {
		panic("crdt: LocalDelete position out of range")
	}
	target := r.nodes[r.visibleNode(pos)].id
	r.clock++
	op := Op{
		Kind:   OpDelete,
		ID:     ID{Replica: r.replica, Counter: r.clock},
		Target: target,
	}
	if res, err := r.Apply(op); err != nil || res != Applied {
		panic("crdt: local delete failed to apply: " + res.String())
	}
	return op
}

// visibleNode returns the arena index of the pos-th non-deleted element.
// O(n) list walk; see docs/CRDT.md for the order-statistic-tree upgrade path.
func (r *RGA) visibleNode(pos int) int32 {
	seen := -1
	for cur := r.nodes[0].next; cur != none; cur = r.nodes[cur].next {
		if !r.nodes[cur].deleted {
			seen++
			if seen == pos {
				return cur
			}
		}
	}
	panic("crdt: visible position out of range")
}

// IDAt returns the identity of the visible element at pos, or RootID for
// pos < 0. Used to express cursors as stable identities instead of indices.
func (r *RGA) IDAt(pos int) ID {
	if pos < 0 || r.visible == 0 {
		return RootID
	}
	if pos >= r.visible {
		pos = r.visible - 1
	}
	return r.nodes[r.visibleNode(pos)].id
}

// VisibleIndexOf maps an element identity back to a visible index: the number
// of visible elements at or before id. For a tombstoned or unknown id this
// degrades to the position where the element used to be, which is exactly the
// right behavior for remote cursors.
func (r *RGA) VisibleIndexOf(id ID) int {
	if id.IsRoot() {
		return 0
	}
	n := 0
	for cur := r.nodes[0].next; cur != none; cur = r.nodes[cur].next {
		if !r.nodes[cur].deleted {
			n++
		}
		if r.nodes[cur].id == id {
			return n
		}
	}
	return n
}

// Text materializes the visible document.
func (r *RGA) Text() string {
	var b strings.Builder
	b.Grow(r.visible)
	for cur := r.nodes[0].next; cur != none; cur = r.nodes[cur].next {
		if !r.nodes[cur].deleted {
			b.WriteRune(r.nodes[cur].value)
		}
	}
	return b.String()
}

// StateDigest is a collision-resistant fingerprint of the full replica state
// — element order, identities, values, and tombstones. Two replicas with
// equal digests are byte-identical, which is the convergence check the test
// suite uses (strictly stronger than comparing visible text).
func (r *RGA) StateDigest() string {
	h := sha256.New()
	var buf [8]byte
	for cur := r.nodes[0].next; cur != none; cur = r.nodes[cur].next {
		n := &r.nodes[cur]
		h.Write([]byte(n.id.Replica))
		binary.LittleEndian.PutUint64(buf[:], n.id.Counter)
		h.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(n.value))
		h.Write(buf[:])
		if n.deleted {
			h.Write([]byte{1})
		} else {
			h.Write([]byte{0})
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}
