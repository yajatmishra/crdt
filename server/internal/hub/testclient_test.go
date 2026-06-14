package hub_test

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/yajatmishra/crdt-collab/server/internal/crdt"
	"github.com/yajatmishra/crdt-collab/server/internal/protocol"
)

// testClient is a full protocol implementation: it maintains a local replica,
// buffers unacknowledged ops, trims the buffer on echo (or on snapshot
// welcome), edits while offline, and resends after reconnecting — the same
// state machine as web/src/session.ts. The integration tests drive it through
// every network failure mode the system claims to survive.
type testClient struct {
	t       *testing.T
	baseURL string
	doc     string
	replica string

	mu       sync.Mutex
	conn     *websocket.Conn
	rga      *crdt.RGA
	lastSeq  uint64
	pending  []crdt.Op // sent-but-unacknowledged + offline-buffered, generation order
	peers    map[string]protocol.Peer
	welcomed bool
	errMsg   string

	wmu        sync.Mutex
	readerDone chan struct{}
}

// dialRaw opens a bare WebSocket for tests that speak the protocol manually.
func dialRaw(wsURL string) (*websocket.Conn, interface{}, error) {
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	return conn, resp, err
}

func dialClient(t *testing.T, baseURL, doc, replica string) *testClient {
	c := &testClient{
		t:       t,
		baseURL: baseURL,
		doc:     doc,
		replica: replica,
		rga:     crdt.New(replica),
		peers:   make(map[string]protocol.Peer),
	}
	c.connect()
	c.waitFor("welcome", func() bool { return c.welcomed })
	return c
}

// connect dials and sends hello with our last applied seq; reconnection is
// the same call (state survives in c).
func (c *testClient) connect() {
	c.t.Helper()
	wsURL := strings.Replace(c.baseURL, "http", "ws", 1) + "/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		c.t.Fatalf("dial: %v", err)
	}
	c.mu.Lock()
	c.conn = conn
	c.welcomed = false
	lastSeq := c.lastSeq
	c.mu.Unlock()

	c.write(protocol.Msg{
		Type: protocol.TypeHello, Doc: c.doc, Replica: c.replica,
		Name: c.replica, LastSeq: lastSeq,
	})
	c.readerDone = make(chan struct{})
	go c.reader(conn, c.readerDone)
}

func (c *testClient) reader(conn *websocket.Conn, done chan struct{}) {
	defer close(done)
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		m, err := protocol.Decode(data)
		if err != nil {
			c.t.Errorf("client %s: bad frame: %v", c.replica, err)
			return
		}
		switch m.Type {
		case protocol.TypeWelcome:
			c.onWelcome(m)
		case protocol.TypeOps:
			c.mu.Lock()
			for _, so := range m.SeqOps {
				c.applySeqOpLocked(so)
			}
			c.mu.Unlock()
		case protocol.TypePresence:
			c.mu.Lock()
			if m.Peer != nil {
				if m.Gone {
					delete(c.peers, m.Peer.Replica)
				} else {
					c.peers[m.Peer.Replica] = *m.Peer
				}
			}
			c.mu.Unlock()
		case protocol.TypeError:
			c.mu.Lock()
			c.errMsg = m.Msg
			c.mu.Unlock()
		}
	}
}

func (c *testClient) onWelcome(m protocol.Msg) {
	c.mu.Lock()
	if m.Snapshot != nil {
		r, err := crdt.Load(c.replica, *m.Snapshot)
		if err != nil {
			c.mu.Unlock()
			c.t.Errorf("client %s: corrupt snapshot: %v", c.replica, err)
			return
		}
		c.rga = r
		// Trim pending ops whose effect the server already has (our resend
		// raced an earlier ack), then replay survivors on top — replaying
		// also advances the clock past every buffered counter, so new local
		// ops can never collide with buffered IDs.
		keep := c.pending[:0]
		for _, op := range c.pending {
			if op.Kind == crdt.OpInsert && c.rga.Contains(op.ID) {
				continue
			}
			if op.Kind == crdt.OpDelete && c.rga.Tombstoned(op.Target) {
				continue
			}
			keep = append(keep, op)
			if _, err := c.rga.Apply(op); err != nil {
				c.t.Errorf("client %s: replay pending: %v", c.replica, err)
			}
		}
		c.pending = keep
	} else {
		for _, so := range m.SeqOps {
			c.applySeqOpLocked(so)
		}
	}
	if m.Seq > c.lastSeq {
		c.lastSeq = m.Seq
	}
	for _, p := range m.Peers {
		c.peers[p.Replica] = p
	}
	c.welcomed = true
	resend := append([]crdt.Op(nil), c.pending...)
	c.mu.Unlock()

	if len(resend) > 0 {
		c.write(protocol.Msg{Type: protocol.TypeOps, Ops: resend})
	}
}

func (c *testClient) applySeqOpLocked(so protocol.SeqOp) {
	if _, err := c.rga.Apply(so.Op); err != nil {
		c.t.Errorf("client %s: apply seq %d: %v", c.replica, so.Seq, err)
	}
	if so.Seq > c.lastSeq {
		c.lastSeq = so.Seq
	}
	if so.Op.ID.Replica == c.replica {
		// Echo of our own op: the durability ack. Drop it from the buffer.
		for i, p := range c.pending {
			if p.ID == so.Op.ID {
				c.pending = append(c.pending[:i], c.pending[i+1:]...)
				break
			}
		}
	}
}

// write is best-effort: while disconnected it fails silently and the ops
// stay in pending, exactly like a real offline client.
func (c *testClient) write(m protocol.Msg) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()
	if conn != nil {
		_ = conn.WriteMessage(websocket.TextMessage, protocol.Encode(m))
	}
}

// typeText generates and sends insert ops for s at visible position pos.
func (c *testClient) typeText(pos int, s string) {
	c.mu.Lock()
	var ops []crdt.Op
	for i, ch := range []rune(s) {
		op := c.rga.LocalInsert(pos+i, ch)
		c.pending = append(c.pending, op)
		ops = append(ops, op)
	}
	c.mu.Unlock()
	c.write(protocol.Msg{Type: protocol.TypeOps, Ops: ops})
}

func (c *testClient) deleteAt(pos, count int) {
	c.mu.Lock()
	var ops []crdt.Op
	for i := 0; i < count; i++ {
		op := c.rga.LocalDelete(pos)
		c.pending = append(c.pending, op)
		ops = append(ops, op)
	}
	c.mu.Unlock()
	c.write(protocol.Msg{Type: protocol.TypeOps, Ops: ops})
}

func (c *testClient) sendPresence(name string, cursor crdt.ID) {
	c.write(protocol.Msg{Type: protocol.TypePresence, Peer: &protocol.Peer{Replica: c.replica, Name: name, Cursor: cursor}})
}

// sendRaw lets tests inject arbitrary frames (duplicates, garbage).
func (c *testClient) sendRaw(m protocol.Msg) { c.write(m) }

func (c *testClient) disconnect() {
	c.mu.Lock()
	conn := c.conn
	c.conn = nil
	c.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
	<-c.readerDone
}

func (c *testClient) reconnect() {
	c.connect()
	c.waitFor("welcome after reconnect", func() bool { return c.welcomed })
}

func (c *testClient) text() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rga.Text()
}

func (c *testClient) digest() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rga.StateDigest()
}

func (c *testClient) pendingCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pending)
}

func (c *testClient) lastError() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.errMsg
}

func (c *testClient) peer(replica string) (protocol.Peer, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p, ok := c.peers[replica]
	return p, ok
}

// waitFor polls cond (under c.mu) until it holds or the deadline passes.
func (c *testClient) waitFor(what string, cond func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		ok := cond()
		c.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.mu.Lock()
	text, pending, lastSeq, errMsg := c.rga.Text(), len(c.pending), c.lastSeq, c.errMsg
	c.mu.Unlock()
	c.t.Fatalf("client %s: timed out waiting for %s (text=%q pending=%d lastSeq=%d err=%q)",
		c.replica, what, text, pending, lastSeq, errMsg)
}

// waitConverged waits until every client has an empty resend buffer and all
// replica states are byte-identical.
func waitConverged(t *testing.T, clients ...*testClient) {
	t.Helper()
	first := clients[0]
	first.waitFor("convergence", func() bool {
		// cond runs under first.mu; take care with other clients' locks.
		if len(first.pending) != 0 {
			return false
		}
		d := first.rga.StateDigest()
		for _, other := range clients[1:] {
			other.mu.Lock()
			ok := len(other.pending) == 0 && other.rga.StateDigest() == d
			other.mu.Unlock()
			if !ok {
				return false
			}
		}
		return true
	})
}
