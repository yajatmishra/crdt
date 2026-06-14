package store

import (
	"context"
	"sync"

	"github.com/yajatmishra/crdt-collab/server/internal/crdt"
	"github.com/yajatmishra/crdt-collab/server/internal/protocol"
)

// Memory is an in-process Store with the exact semantics of the Postgres
// implementation (the shared conformance suite in store_test.go runs against
// both). Used by tests and by `server -dev`; because hub logic only sees the
// Store interface, everything exercised against Memory holds for Postgres.
type Memory struct {
	mu   sync.Mutex
	docs map[string]*memDoc
}

type memDoc struct {
	ops   []protocol.SeqOp // dense: ops[i].Seq == uint64(i)+1
	seen  map[crdt.ID]struct{}
	snaps []memSnap // ascending seq
}

type memSnap struct {
	seq  uint64
	snap crdt.Snapshot
}

func NewMemory() *Memory {
	return &Memory{docs: make(map[string]*memDoc)}
}

func (m *Memory) EnsureDoc(_ context.Context, doc string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ensure(doc)
	return nil
}

func (m *Memory) ensure(doc string) *memDoc {
	d, ok := m.docs[doc]
	if !ok {
		d = &memDoc{seen: make(map[crdt.ID]struct{})}
		m.docs[doc] = d
	}
	return d
}

func (m *Memory) AppendOps(_ context.Context, doc string, ops []crdt.Op) ([]protocol.SeqOp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.docs[doc]
	if !ok {
		return nil, ErrNoDoc
	}
	var out []protocol.SeqOp
	for _, op := range ops {
		if _, dup := d.seen[op.ID]; dup {
			continue
		}
		d.seen[op.ID] = struct{}{}
		so := protocol.SeqOp{Seq: uint64(len(d.ops)) + 1, Op: op}
		d.ops = append(d.ops, so)
		out = append(out, so)
	}
	return out, nil
}

func (m *Memory) OpsAfter(_ context.Context, doc string, after, until uint64) ([]protocol.SeqOp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.docs[doc]
	if !ok {
		return nil, ErrNoDoc
	}
	if until == 0 || until > uint64(len(d.ops)) {
		until = uint64(len(d.ops))
	}
	if after >= until {
		return nil, nil
	}
	out := make([]protocol.SeqOp, until-after)
	copy(out, d.ops[after:until])
	return out, nil
}

func (m *Memory) LastSeq(_ context.Context, doc string) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.docs[doc]
	if !ok {
		return 0, ErrNoDoc
	}
	return uint64(len(d.ops)), nil
}

func (m *Memory) SaveSnapshot(_ context.Context, doc string, seq uint64, snap crdt.Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.docs[doc]
	if !ok {
		return ErrNoDoc
	}
	for _, s := range d.snaps {
		if s.seq == seq {
			return nil // deterministic state at a seq: duplicate save is a no-op
		}
	}
	d.snaps = append(d.snaps, memSnap{seq: seq, snap: snap})
	// Keep ascending order even if saves arrive out of order.
	for i := len(d.snaps) - 1; i > 0 && d.snaps[i].seq < d.snaps[i-1].seq; i-- {
		d.snaps[i], d.snaps[i-1] = d.snaps[i-1], d.snaps[i]
	}
	return nil
}

func (m *Memory) LatestSnapshot(_ context.Context, doc string) (crdt.Snapshot, uint64, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.docs[doc]
	if !ok || len(d.snaps) == 0 {
		return crdt.Snapshot{}, 0, false, nil
	}
	last := d.snaps[len(d.snaps)-1]
	return last.snap, last.seq, true, nil
}

func (m *Memory) Close() {}
