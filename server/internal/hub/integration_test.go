package hub_test

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/yajatmishra/crdt-collab/server/internal/crdt"
	"github.com/yajatmishra/crdt-collab/server/internal/hub"
	"github.com/yajatmishra/crdt-collab/server/internal/protocol"
	"github.com/yajatmishra/crdt-collab/server/internal/pubsub"
	"github.com/yajatmishra/crdt-collab/server/internal/server"
	"github.com/yajatmishra/crdt-collab/server/internal/store"
)

// newServer boots a full server instance (hub + HTTP + WebSocket) on the
// given store and bus. Cleanup order matters: the hub must close first so
// actor retirement tears down live WebSocket handlers before httptest waits
// on them.
func newServer(t *testing.T, st store.Store, bus pubsub.PubSub, cfg hub.Config) (*hub.Hub, *httptest.Server) {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg.Logger = log
	h := hub.New(st, bus, cfg)
	srv := httptest.NewServer(server.Handler(h, "", []string{"*"}, log))
	t.Cleanup(srv.Close)
	t.Cleanup(h.Close)
	return h, srv
}

func TestConcurrentEditingConverges(t *testing.T) {
	st := store.NewMemory()
	_, srv := newServer(t, st, pubsub.NewMemory(), hub.Config{})

	a := dialClient(t, srv.URL, "doc1", "alice")
	b := dialClient(t, srv.URL, "doc1", "bob")
	c := dialClient(t, srv.URL, "doc1", "carol")

	// All three hammer the document concurrently from the same (empty)
	// starting view — every op lands at contested positions.
	a.typeText(0, "aaaa")
	b.typeText(0, "bbbb")
	c.typeText(0, "cccc")
	waitConverged(t, a, b, c)

	// Edit on top of the merged state, including deletes.
	a.deleteAt(0, 2)
	b.typeText(4, "BB")
	c.typeText(0, "C")
	waitConverged(t, a, b, c)

	text := a.text()
	if len([]rune(text)) != 12-2+2+1 {
		t.Fatalf("unexpected length: %q", text)
	}
}

func TestServerMaterializedViewMatchesClients(t *testing.T) {
	st := store.NewMemory()
	h, srv := newServer(t, st, pubsub.NewMemory(), hub.Config{})

	a := dialClient(t, srv.URL, "doc1", "alice")
	b := dialClient(t, srv.URL, "doc1", "bob")
	a.typeText(0, "hello ")
	b.typeText(0, "world ")
	waitConverged(t, a, b)

	text, seq, err := h.Text("doc1")
	if err != nil {
		t.Fatal(err)
	}
	if text != a.text() {
		t.Fatalf("server %q != client %q", text, a.text())
	}
	if seq != 12 {
		t.Fatalf("server applied seq = %d, want 12", seq)
	}
}

// The headline failure scenario: a client goes offline, keeps editing, the
// rest of the world keeps editing too, and the client reconnects. The
// offline ops replay from the resend buffer; the missed ops arrive as
// welcome backfill; everyone converges.
func TestOfflineEditingThenReconnect(t *testing.T) {
	st := store.NewMemory()
	_, srv := newServer(t, st, pubsub.NewMemory(), hub.Config{})

	a := dialClient(t, srv.URL, "doc1", "alice")
	b := dialClient(t, srv.URL, "doc1", "bob")

	a.typeText(0, "base ")
	waitConverged(t, a, b)

	a.disconnect()

	// Partition: both sides edit independently.
	a.typeText(5, "offline-by-alice ") // buffered locally, not sent
	b.typeText(5, "online-by-bob ")
	b.waitFor("bob's own echo", func() bool { return len(b.pending) == 0 })

	if a.pendingCount() == 0 {
		t.Fatal("alice should have buffered offline ops")
	}
	if strings.Contains(b.text(), "offline-by-alice") {
		t.Fatal("partition leaked")
	}

	a.reconnect()
	waitConverged(t, a, b)

	for _, frag := range []string{"base ", "offline-by-alice ", "online-by-bob "} {
		if !strings.Contains(a.text(), frag) {
			t.Fatalf("lost %q after reconnect: %q", frag, a.text())
		}
	}
}

// Reconnecting with a stale lastSeq must backfill exactly the missed suffix;
// reconnecting with lastSeq=0 must deliver a full snapshot. Both paths end
// in identical state.
func TestReconnectBackfillAndSnapshotPathsAgree(t *testing.T) {
	st := store.NewMemory()
	_, srv := newServer(t, st, pubsub.NewMemory(), hub.Config{})

	a := dialClient(t, srv.URL, "doc1", "alice")
	a.typeText(0, "0123456789")
	a.waitFor("ack", func() bool { return len(a.pending) == 0 })

	// Path 1: incremental.
	incr := dialClient(t, srv.URL, "doc1", "incr")
	incr.disconnect()
	a.typeText(10, "ABCDE")
	a.waitFor("ack", func() bool { return len(a.pending) == 0 })
	incr.reconnect()

	// Path 2: fresh snapshot join.
	fresh := dialClient(t, srv.URL, "doc1", "fresh")

	waitConverged(t, a, incr, fresh)
	if a.text() != "0123456789ABCDE" {
		t.Fatalf("text: %q", a.text())
	}
}

// Duplicate frames on the wire (retry storms, zombie connections) must not
// duplicate persisted operations or corrupt any replica.
func TestDuplicateWireDeliveryIsIdempotent(t *testing.T) {
	st := store.NewMemory()
	_, srv := newServer(t, st, pubsub.NewMemory(), hub.Config{})

	a := dialClient(t, srv.URL, "doc1", "alice")
	b := dialClient(t, srv.URL, "doc1", "bob")

	a.typeText(0, "once")
	a.waitFor("ack", func() bool { return len(a.pending) == 0 })

	// Replay alice's entire history three more times, raw.
	a.mu.Lock()
	history := make([]crdt.Op, 0)
	snap := a.rga.Snapshot()
	a.mu.Unlock()
	for _, n := range snap.Nodes {
		history = append(history, crdt.Op{Kind: crdt.OpInsert, ID: n.ID, Parent: n.Parent, Value: n.Value})
	}
	for i := 0; i < 3; i++ {
		a.sendRaw(protocol.Msg{Type: protocol.TypeOps, Ops: history})
	}
	b.typeText(0, "sync-marker ") // a later op whose echo brackets the dups
	waitConverged(t, a, b)

	if got := a.text(); got != "sync-marker once" {
		t.Fatalf("duplicates corrupted state: %q", got)
	}
	last, err := st.LastSeq(context.Background(), "doc1")
	if err != nil {
		t.Fatal(err)
	}
	if want := uint64(len("once") + len("sync-marker ")); last != want {
		t.Fatalf("log has %d ops, want %d — duplicates were persisted", last, want)
	}
}

// Two server instances share Postgres-equivalent storage and a bus, each
// serving one client: the horizontal-scaling topology.
func TestTwoInstancesConverge(t *testing.T) {
	st := store.NewMemory()
	bus := pubsub.NewMemory()
	cfg := hub.Config{PollInterval: 100 * time.Millisecond} // fast anti-entropy
	_, srv1 := newServer(t, st, bus, cfg)
	_, srv2 := newServer(t, st, bus, cfg)

	a := dialClient(t, srv1.URL, "doc1", "alice")
	b := dialClient(t, srv2.URL, "doc1", "bob")

	a.typeText(0, "from-instance-one ")
	b.typeText(0, "from-instance-two ")
	waitConverged(t, a, b)

	if !strings.Contains(a.text(), "from-instance-one") || !strings.Contains(a.text(), "from-instance-two") {
		t.Fatalf("cross-instance merge missing content: %q", a.text())
	}

	// Concurrent burst across instances.
	for i := 0; i < 20; i++ {
		a.typeText(0, "x")
		b.typeText(0, "y")
	}
	waitConverged(t, a, b)
}

// Kill the server (graceful), boot a new instance on the same store, and
// verify both recovery paths: snapshot+tail load on the server, and both
// kinds of client rejoin.
func TestServerRestartRecovers(t *testing.T) {
	st := store.NewMemory()
	cfg := hub.Config{SnapshotEvery: 4} // force several snapshots
	h1, srv1 := newServer(t, st, pubsub.NewMemory(), cfg)

	a := dialClient(t, srv1.URL, "doc1", "alice")
	a.typeText(0, "written before the crash")
	a.waitFor("ack", func() bool { return len(a.pending) == 0 })
	seqBefore := a.lastSeq
	a.disconnect()

	h1.Close()
	srv1.Close()

	_, srv2 := newServer(t, st, pubsub.NewMemory(), cfg)

	// Returning client with state: incremental rejoin.
	a.baseURL = srv2.URL
	a.reconnect()
	// Fresh client: snapshot join.
	fresh := dialClient(t, srv2.URL, "doc1", "fresh")
	waitConverged(t, a, fresh)

	if a.text() != "written before the crash" {
		t.Fatalf("lost data across restart: %q", a.text())
	}
	if a.lastSeq != seqBefore {
		t.Fatalf("seq changed across restart: %d -> %d", seqBefore, a.lastSeq)
	}
}

// The replay audit as a test: after snapshots and compaction-eligible
// history accumulate, replaying the raw log from genesis must equal the
// snapshot+tail loading path.
func TestLogReplayEqualsSnapshotPlusTail(t *testing.T) {
	st := store.NewMemory()
	_, srv := newServer(t, st, pubsub.NewMemory(), hub.Config{SnapshotEvery: 5})

	a := dialClient(t, srv.URL, "doc1", "alice")
	b := dialClient(t, srv.URL, "doc1", "bob")
	a.typeText(0, "interleaved ")
	b.typeText(0, "history ")
	waitConverged(t, a, b)
	a.deleteAt(0, 4)
	b.typeText(2, "zz")
	waitConverged(t, a, b)

	ctx := context.Background()
	ops, err := st.OpsAfter(ctx, "doc1", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	replayed := crdt.New("replay")
	for _, so := range ops {
		if _, err := replayed.Apply(so.Op); err != nil {
			t.Fatalf("seq %d: %v", so.Seq, err)
		}
	}
	if replayed.PendingCount() != 0 {
		t.Fatal("log is causally incomplete")
	}

	snap, snapSeq, ok, err := st.LatestSnapshot(ctx, "doc1")
	if err != nil || !ok {
		t.Fatalf("expected a snapshot (SnapshotEvery=5): ok=%v err=%v", ok, err)
	}
	fromSnap, err := crdt.Load("audit", snap)
	if err != nil {
		t.Fatal(err)
	}
	tail, err := st.OpsAfter(ctx, "doc1", snapSeq, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, so := range tail {
		if _, err := fromSnap.Apply(so.Op); err != nil {
			t.Fatal(err)
		}
	}

	if replayed.StateDigest() != fromSnap.StateDigest() {
		t.Fatal("log replay and snapshot+tail diverged")
	}
	if replayed.StateDigest() != a.digest() {
		t.Fatal("persisted history diverged from live clients")
	}
}

func TestPresenceJoinUpdateLeave(t *testing.T) {
	st := store.NewMemory()
	_, srv := newServer(t, st, pubsub.NewMemory(), hub.Config{})

	a := dialClient(t, srv.URL, "doc1", "alice")
	b := dialClient(t, srv.URL, "doc1", "bob")

	a.typeText(0, "abc")
	waitConverged(t, a, b)

	a.mu.Lock()
	cursor := a.rga.IDAt(1)
	a.mu.Unlock()
	a.sendPresence("Alice", cursor)

	b.waitFor("alice presence", func() bool {
		p, ok := b.peers["alice"]
		return ok && p.Name == "Alice" && p.Cursor == cursor
	})

	a.disconnect()
	b.waitFor("alice gone", func() bool {
		_, ok := b.peers["alice"]
		return !ok
	})
}

// Protocol abuse must produce a clean error close, never a corrupted doc.
func TestMalformedTrafficIsRejected(t *testing.T) {
	st := store.NewMemory()
	_, srv := newServer(t, st, pubsub.NewMemory(), hub.Config{})

	t.Run("op referencing unknown element", func(t *testing.T) {
		c := dialClient(t, srv.URL, "doc-bad1", "mallory")
		c.sendRaw(protocol.Msg{Type: protocol.TypeOps, Ops: []crdt.Op{{
			Kind: crdt.OpInsert, ID: crdt.ID{Replica: "mallory", Counter: 100},
			Parent: crdt.ID{Replica: "ghost", Counter: 9}, Value: "x",
		}}})
		c.waitFor("rejection", func() bool { return c.errMsg != "" })
		if !strings.Contains(c.lastError(), "unknown element") {
			t.Fatalf("unexpected error: %q", c.lastError())
		}
	})

	t.Run("structurally invalid op", func(t *testing.T) {
		c := dialClient(t, srv.URL, "doc-bad2", "mallory")
		c.sendRaw(protocol.Msg{Type: protocol.TypeOps, Ops: []crdt.Op{{
			Kind: crdt.OpInsert, ID: crdt.ID{Replica: "mallory", Counter: 1}, Value: "too long",
		}}})
		c.waitFor("rejection", func() bool { return c.errMsg != "" })
	})

	t.Run("ops before hello", func(t *testing.T) {
		wsURL := strings.Replace(srv.URL, "http", "ws", 1) + "/ws"
		conn, _, err := dialRaw(wsURL)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.WriteMessage(1, protocol.Encode(protocol.Msg{Type: protocol.TypeOps}))
		_, data, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("expected error frame, got close: %v", err)
		}
		m, _ := protocol.Decode(data)
		if m.Type != protocol.TypeError {
			t.Fatalf("got %+v", m)
		}
	})
}
