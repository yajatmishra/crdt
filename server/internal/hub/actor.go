package hub

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/yajatmishra/crdt-collab/server/internal/crdt"
	"github.com/yajatmishra/crdt-collab/server/internal/protocol"
	"github.com/yajatmishra/crdt-collab/server/internal/pubsub"
)

// busMsg is the cross-instance envelope. Instance lets a hub ignore its own
// publications (it already broadcast locally before publishing).
type busMsg struct {
	Instance string           `json:"i"`
	SeqOps   []protocol.SeqOp `json:"ops,omitempty"`
	Peer     *protocol.Peer   `json:"peer,omitempty"`
	Gone     bool             `json:"gone,omitempty"`
}

type peerEntry struct {
	peer protocol.Peer
	seen time.Time
}

// actor owns one document on one instance. Every field below `ready` is
// confined to the actor goroutine: external callers interact only through
// do(), which runs closures inside that goroutine.
type actor struct {
	h   *Hub
	doc string

	mailbox  chan func()
	ready    chan struct{} // closed when load finishes; loadErr set on failure
	loadErr  error
	loopDone chan struct{}
	done     chan struct{} // closed at retirement; unblocks do() senders

	crdt     *crdt.RGA
	applied  uint64 // in-memory state == fold of log prefix [1, applied]
	dirty    int    // ops applied since the last snapshot
	sub      pubsub.Subscription
	clients  map[*Client]struct{}
	peers    map[string]peerEntry
	idle     *time.Timer
	stopped  bool
	quitting bool
}

func newActor(h *Hub, doc string) *actor {
	return &actor{
		h:        h,
		doc:      doc,
		mailbox:  make(chan func(), 256),
		ready:    make(chan struct{}),
		loopDone: make(chan struct{}),
		done:     make(chan struct{}),
		clients:  make(map[*Client]struct{}),
		peers:    make(map[string]peerEntry),
	}
}

// start subscribes to the bus *before* loading from the store so no op can
// fall between "state read" and "subscription active": anything published
// during loading sits in the subscription buffer and is ingested (or
// deduplicated) by the loop.
func (a *actor) start() {
	defer close(a.loopDone)
	a.loadErr = a.load()
	close(a.ready)
	if a.loadErr != nil {
		a.h.unregister(a)
		close(a.done)
		if a.sub != nil {
			_ = a.sub.Close()
		}
		return
	}
	a.run()
}

func (a *actor) load() error {
	ctx, cancel := a.h.storeCtx()
	defer cancel()

	sub, err := a.h.bus.Subscribe(ctx, "doc:"+a.doc)
	if err != nil {
		return fmt.Errorf("hub: subscribe %q: %w", a.doc, err)
	}
	a.sub = sub

	if err := a.h.store.EnsureDoc(ctx, a.doc); err != nil {
		return fmt.Errorf("hub: ensure doc %q: %w", a.doc, err)
	}

	snap, snapSeq, ok, err := a.h.store.LatestSnapshot(ctx, a.doc)
	if err != nil {
		return fmt.Errorf("hub: load snapshot %q: %w", a.doc, err)
	}
	if ok {
		// The server replica never generates ops, so its replica ID is
		// never embedded in an element; "server" is purely diagnostic.
		r, err := crdt.Load("server", snap)
		if err != nil {
			return fmt.Errorf("hub: corrupt snapshot for %q at seq %d: %w", a.doc, snapSeq, err)
		}
		a.crdt = r
		a.applied = snapSeq
	} else {
		a.crdt = crdt.New("server")
	}

	tail, err := a.h.store.OpsAfter(ctx, a.doc, a.applied, 0)
	if err != nil {
		return fmt.Errorf("hub: load op tail %q: %w", a.doc, err)
	}
	a.ingest(tail, false)
	return nil
}

func (a *actor) run() {
	poll := time.NewTicker(a.h.cfg.PollInterval)
	defer poll.Stop()
	a.idle = time.NewTimer(a.h.cfg.IdleTimeout)
	defer a.idle.Stop()

	for {
		select {
		case fn := <-a.mailbox:
			fn()
		case payload, ok := <-a.sub.C():
			if ok {
				a.onBus(payload)
			}
		case <-poll.C:
			a.broadcastSeqOps(a.catchUp())
			a.prunePeers()
		case <-a.idle.C:
			if len(a.clients) == 0 {
				a.quitting = true
			}
		}
		if a.quitting {
			a.retire()
			return
		}
	}
}

// retire flushes a final snapshot, removes the actor from the hub, closes
// remaining clients, and drains the mailbox so no caller blocks forever.
func (a *actor) retire() {
	a.stopped = true
	a.h.unregister(a)
	a.maybeSnapshot(true)
	_ = a.sub.Close()
	for c := range a.clients {
		c.close()
	}
	close(a.done)
	for {
		select {
		case fn := <-a.mailbox:
			fn() // closures observe a.stopped and answer errRetired
		default:
			return
		}
	}
}

// do schedules fn on the actor goroutine. Returns errRetired if the actor
// has shut down; fn itself must also check a.stopped because it may be
// drained after retirement.
func (a *actor) do(fn func()) error {
	select {
	case a.mailbox <- fn:
		return nil
	case <-a.done:
		return errRetired
	}
}

// ingest applies sequence-stamped ops in order, maintaining the dense-prefix
// invariant. Already-applied seqs are skipped (idempotent); a gap is filled
// from the store when fillGaps is set, otherwise the op is left for the
// anti-entropy poll. Returns exactly the ops newly applied, in seq order.
func (a *actor) ingest(sops []protocol.SeqOp, fillGaps bool) []protocol.SeqOp {
	var out []protocol.SeqOp
	for _, so := range sops {
		if so.Seq <= a.applied {
			continue
		}
		if so.Seq > a.applied+1 && fillGaps {
			ctx, cancel := a.h.storeCtx()
			gap, err := a.h.store.OpsAfter(ctx, a.doc, a.applied, so.Seq-1)
			cancel()
			if err != nil {
				a.h.log.Error("gap fill failed", "doc", a.doc, "applied", a.applied, "incoming", so.Seq, "err", err)
			} else {
				out = append(out, a.ingest(gap, false)...)
			}
		}
		if so.Seq != a.applied+1 {
			continue // unresolved gap; the poll will repair
		}
		res, err := a.crdt.Apply(so.Op)
		if err != nil {
			// A structurally invalid op in the log should be impossible
			// (validated before persist). Skip but keep the prefix dense.
			a.h.log.Error("corrupt op in log", "doc", a.doc, "seq", so.Seq, "err", err)
			a.applied = so.Seq
			continue
		}
		if res == crdt.Deferred {
			// Violates invariant 2 (deps always have smaller seqs); loudly
			// observable in tests via this log.
			a.h.log.Error("op deferred during in-order application", "doc", a.doc, "seq", so.Seq)
		}
		a.applied = so.Seq
		a.dirty++
		out = append(out, so)
	}
	return out
}

// catchUp reconciles with the store: fetch and apply anything past our
// applied prefix. Returns the newly applied ops so callers can broadcast.
func (a *actor) catchUp() []protocol.SeqOp {
	ctx, cancel := a.h.storeCtx()
	defer cancel()
	last, err := a.h.store.LastSeq(ctx, a.doc)
	if err != nil {
		a.h.log.Error("catch-up LastSeq failed", "doc", a.doc, "err", err)
		return nil
	}
	if last <= a.applied {
		return nil
	}
	sops, err := a.h.store.OpsAfter(ctx, a.doc, a.applied, 0)
	if err != nil {
		a.h.log.Error("catch-up OpsAfter failed", "doc", a.doc, "err", err)
		return nil
	}
	return a.ingest(sops, false)
}

func (a *actor) onBus(payload []byte) {
	var m busMsg
	if err := json.Unmarshal(payload, &m); err != nil {
		a.h.log.Error("bad bus message", "doc", a.doc, "err", err)
		return
	}
	if m.Instance == a.h.instance {
		return
	}
	if len(m.SeqOps) > 0 {
		a.broadcastSeqOps(a.ingest(m.SeqOps, true))
	}
	if m.Peer != nil {
		a.applyPresence(*m.Peer, m.Gone, false)
	}
}

// ---- client-facing handlers (all run on the actor goroutine) ----

func (a *actor) handleJoin(c *Client, lastSeq uint64) error {
	if a.stopped {
		return errRetired
	}
	if lastSeq > a.applied {
		a.broadcastSeqOps(a.catchUp())
	}
	welcome := protocol.Msg{Type: protocol.TypeWelcome, Seq: a.applied}
	if lastSeq > 0 && lastSeq <= a.applied {
		// Incremental sync: everything the client missed, from the log.
		ctx, cancel := a.h.storeCtx()
		backfill, err := a.h.store.OpsAfter(ctx, a.doc, lastSeq, a.applied)
		cancel()
		if err != nil {
			return fmt.Errorf("hub: backfill %q after %d: %w", a.doc, lastSeq, err)
		}
		welcome.SeqOps = backfill
	} else {
		// Fresh client — or one claiming a future seq (e.g. the store was
		// reset); a full snapshot resolves both.
		snap := a.crdt.Snapshot()
		welcome.Snapshot = &snap
	}
	for _, e := range a.peers {
		welcome.Peers = append(welcome.Peers, e.peer)
	}
	// Registration and welcome are one atomic step inside the actor: every
	// broadcast after this point is queued behind the welcome on c.send, so
	// the client observes a consistent stream with no missed window.
	a.clients[c] = struct{}{}
	a.idle.Stop()
	c.enqueue(protocol.Encode(welcome))
	return nil
}

func (a *actor) handleLeave(c *Client) {
	if _, ok := a.clients[c]; !ok {
		return
	}
	delete(a.clients, c)
	if _, hadPresence := a.peers[c.replica]; hadPresence {
		a.applyPresence(protocol.Peer{Replica: c.replica}, true, true)
	}
	if len(a.clients) == 0 && !a.stopped {
		a.idle.Reset(a.h.cfg.IdleTimeout)
	}
}

// handleClientOps is the write path; see the package comment for the
// invariant ordering (validate → persist → apply → broadcast → publish).
func (a *actor) handleClientOps(c *Client, ops []crdt.Op) {
	if a.stopped {
		return
	}
	fresh, err := a.admit(ops)
	if err != nil {
		c.fail("rejected ops: " + err.Error())
		return
	}
	if len(fresh) == 0 {
		return // pure duplicates (e.g. resend race); nothing to do
	}
	ctx, cancel := a.h.storeCtx()
	seqOps, err := a.h.store.AppendOps(ctx, a.doc, fresh)
	cancel()
	if err != nil {
		// Nothing was applied to memory, so state remains consistent with
		// the log; the client keeps the ops buffered and will resend.
		a.h.log.Error("append failed", "doc", a.doc, "err", err)
		c.fail("storage unavailable, please reconnect")
		return
	}
	a.broadcastSeqOps(a.ingest(seqOps, true))
	a.publish(busMsg{Instance: a.h.instance, SeqOps: seqOps})
	a.maybeSnapshot(false)
}

// admit validates a client batch against local state: structural validity,
// dependency presence (parents/targets must exist locally or earlier in the
// same batch), and CRDT-level duplicate elimination. A missing dependency
// triggers one store catch-up (we may simply be behind) before rejecting.
func (a *actor) admit(ops []crdt.Op) ([]crdt.Op, error) {
	fresh := make([]crdt.Op, 0, len(ops))
	batch := make(map[crdt.ID]struct{}, len(ops))
	caughtUp := false
	for _, op := range ops {
		if err := op.Validate(); err != nil {
			return nil, err
		}
		dep := op.Parent
		if op.Kind == crdt.OpDelete {
			dep = op.Target
		}
		for {
			_, inBatch := batch[dep]
			if dep.IsRoot() || inBatch || a.crdt.Contains(dep) {
				break
			}
			if caughtUp {
				return nil, fmt.Errorf("op %v references unknown element %v", op.ID, dep)
			}
			a.broadcastSeqOps(a.catchUp())
			caughtUp = true
		}
		if op.Kind == crdt.OpInsert {
			if _, dup := batch[op.ID]; dup || a.crdt.Contains(op.ID) {
				continue // duplicate insert: effect already present or queued
			}
			batch[op.ID] = struct{}{}
		}
		// Deletes are admitted even if the target is already tombstoned:
		// they are distinct ops and the client needs the echo to clear its
		// resend buffer; re-applying a tombstone is a no-op anyway.
		fresh = append(fresh, op)
	}
	return fresh, nil
}

func (a *actor) handlePresence(c *Client, peer protocol.Peer) {
	if a.stopped {
		return
	}
	peer.Replica = c.replica // never trust a frame to speak for another replica
	if peer.Name == "" {
		peer.Name = c.name
	}
	a.applyPresence(peer, false, true)
}

// applyPresence updates the peer table and fans the change out locally;
// publish=true additionally relays it to other instances.
func (a *actor) applyPresence(peer protocol.Peer, gone bool, publish bool) {
	if gone {
		delete(a.peers, peer.Replica)
	} else {
		a.peers[peer.Replica] = peerEntry{peer: peer, seen: time.Now()}
	}
	a.broadcast(protocol.Encode(protocol.Msg{Type: protocol.TypePresence, Peer: &peer, Gone: gone}))
	if publish {
		a.publish(busMsg{Instance: a.h.instance, Peer: &peer, Gone: gone})
	}
}

func (a *actor) prunePeers() {
	cutoff := time.Now().Add(-a.h.cfg.PresenceTTL)
	for replica, e := range a.peers {
		if e.seen.Before(cutoff) {
			a.applyPresence(protocol.Peer{Replica: replica}, true, false)
		}
	}
}

// ---- fan-out helpers ----

func (a *actor) broadcastSeqOps(sops []protocol.SeqOp) {
	if len(sops) == 0 {
		return
	}
	a.broadcast(protocol.Encode(protocol.Msg{Type: protocol.TypeOps, SeqOps: sops}))
}

func (a *actor) broadcast(frame []byte) {
	for c := range a.clients {
		c.enqueue(frame)
	}
}

func (a *actor) publish(m busMsg) {
	payload, err := json.Marshal(m)
	if err != nil {
		panic("hub: marshal busMsg: " + err.Error())
	}
	ctx, cancel := a.h.storeCtx()
	defer cancel()
	if err := a.h.bus.Publish(ctx, "doc:"+a.doc, payload); err != nil {
		// Best-effort by design: peers' anti-entropy polls repair the miss.
		a.h.log.Warn("bus publish failed", "doc", a.doc, "err", err)
	}
}

// maybeSnapshot persists the current state when enough ops have accumulated
// (or unconditionally at retirement if anything changed). Failures are
// logged and retried later: snapshots are an optimization, the log is truth.
func (a *actor) maybeSnapshot(force bool) {
	if a.dirty == 0 || (!force && a.dirty < a.h.cfg.SnapshotEvery) {
		return
	}
	ctx, cancel := a.h.storeCtx()
	defer cancel()
	if err := a.h.store.SaveSnapshot(ctx, a.doc, a.applied, a.crdt.Snapshot()); err != nil {
		a.h.log.Error("snapshot failed", "doc", a.doc, "seq", a.applied, "err", err)
		return
	}
	a.dirty = 0
}
