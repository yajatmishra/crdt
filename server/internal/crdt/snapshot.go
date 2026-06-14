package crdt

import (
	"fmt"
	"unicode/utf8"
)

// SnapNode is one element in a serialized snapshot. Snapshots preserve full
// replica fidelity — identities, parents, values, tombstones, and document
// order — so a replica restored from a snapshot integrates future ops exactly
// as the original would have.
type SnapNode struct {
	ID      ID     `json:"id"`
	Parent  ID     `json:"parent,omitzero"`
	Value   string `json:"value"`
	Deleted bool   `json:"deleted,omitempty"`
}

// Snapshot is the wire/storage form of a replica's integrated state.
//
// Clock is carried explicitly because delete operations consume counters but
// leave no element behind: restoring from nodes alone could under-restore the
// clock and let a replica mint an ID it had already used.
//
// Pending (deferred) ops are deliberately not part of a snapshot: the server
// only snapshots its own state, where every persisted op has been integrated
// (the document actor enforces this before accepting ops).
type Snapshot struct {
	Clock uint64     `json:"clock"`
	Nodes []SnapNode `json:"nodes"`
}

// Snapshot serializes the integrated state in document order.
func (r *RGA) Snapshot() Snapshot {
	s := Snapshot{Clock: r.clock, Nodes: make([]SnapNode, 0, len(r.nodes)-1)}
	for cur := r.nodes[0].next; cur != none; cur = r.nodes[cur].next {
		n := &r.nodes[cur]
		s.Nodes = append(s.Nodes, SnapNode{
			ID:      n.id,
			Parent:  n.parent,
			Value:   string(n.value),
			Deleted: n.deleted,
		})
	}
	return s
}

// Load reconstructs a replica from a snapshot. It validates structural
// invariants rather than trusting the input: every element a node's parent
// refers to must precede it (integration always places a child after its
// parent, so document order is a topological order of the parent forest),
// IDs must be unique, and values must be single code points.
func Load(replica string, s Snapshot) (*RGA, error) {
	r := New(replica)
	prev := int32(0)
	for i, sn := range s.Nodes {
		if sn.ID.IsRoot() {
			return nil, fmt.Errorf("crdt: snapshot node %d has root id", i)
		}
		if _, dup := r.index[sn.ID]; dup {
			return nil, fmt.Errorf("crdt: snapshot has duplicate id %v", sn.ID)
		}
		if _, ok := r.index[sn.Parent]; !ok {
			return nil, fmt.Errorf("crdt: snapshot node %d (%v) references unseen parent %v", i, sn.ID, sn.Parent)
		}
		if utf8.RuneCountInString(sn.Value) != 1 {
			return nil, fmt.Errorf("crdt: snapshot node %d value %q is not one code point", i, sn.Value)
		}
		ch, _ := utf8.DecodeRuneInString(sn.Value)
		ni := int32(len(r.nodes))
		r.nodes = append(r.nodes, node{
			id:      sn.ID,
			parent:  sn.Parent,
			value:   ch,
			deleted: sn.Deleted,
			next:    none,
		})
		r.nodes[prev].next = ni
		r.index[sn.ID] = ni
		if !sn.Deleted {
			r.visible++
		}
		r.observe(sn.ID.Counter)
		prev = ni
	}
	r.observe(s.Clock)
	return r, nil
}
