package hub

import (
	"errors"
	"fmt"
	"regexp"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/yajatmishra/crdt-collab/server/internal/protocol"
)

const (
	writeWait  = 10 * time.Second
	pongWait   = 60 * time.Second
	pingPeriod = 25 * time.Second // must be < pongWait
)

var docIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
var replicaRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// Client is one WebSocket connection bound to one document.
//
// Concurrency: the read pump (Serve) parses frames and dispatches closures
// onto the actor; the write pump serializes outbound frames from the send
// queue. The actor only ever touches `enqueue`, `fail`, and immutable
// fields, so no client state needs locking beyond the close latch.
type Client struct {
	hub   *Hub
	conn  *websocket.Conn
	actor *actor

	send chan []byte
	done chan struct{}
	once sync.Once

	doc     string
	replica string
	name    string
}

// Serve drives a freshly upgraded connection; it blocks until the
// connection dies (the HTTP handler's goroutine is the read pump).
func Serve(h *Hub, conn *websocket.Conn) {
	c := &Client{
		hub:  h,
		conn: conn,
		send: make(chan []byte, h.cfg.SendBuffer),
		done: make(chan struct{}),
	}
	go c.writePump()
	c.readPump()
}

func (c *Client) readPump() {
	defer c.close()
	defer func() {
		if c.actor != nil {
			a := c.actor
			_ = a.do(func() { a.handleLeave(c) }) // errRetired: actor already gone
		}
	}()

	c.conn.SetReadLimit(protocol.MaxMessageBytes)
	resetDeadline := func() error { return c.conn.SetReadDeadline(time.Now().Add(pongWait)) }
	_ = resetDeadline()
	c.conn.SetPongHandler(func(string) error { return resetDeadline() })

	if err := c.handshake(); err != nil {
		c.fail(err.Error())
		return
	}

	for {
		_, data, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		_ = resetDeadline()
		m, err := protocol.Decode(data)
		if err != nil {
			c.fail(err.Error())
			return
		}
		switch m.Type {
		case protocol.TypeOps:
			if len(m.Ops) == 0 {
				continue
			}
			ops := m.Ops
			if err := c.actor.do(func() { c.actor.handleClientOps(c, ops) }); err != nil {
				return // actor retired (shutdown); client will reconnect
			}
		case protocol.TypePresence:
			peer := protocol.Peer{Replica: c.replica, Name: m.Name}
			if m.Peer != nil {
				peer = *m.Peer
			}
			if err := c.actor.do(func() { c.actor.handlePresence(c, peer) }); err != nil {
				return
			}
		default:
			c.fail(fmt.Sprintf("unexpected message type %q", m.Type))
			return
		}
	}
}

// handshake consumes the hello frame and joins the document actor.
func (c *Client) handshake() error {
	_, data, err := c.conn.ReadMessage()
	if err != nil {
		return fmt.Errorf("expected hello: %w", err)
	}
	m, err := protocol.Decode(data)
	if err != nil {
		return err
	}
	if m.Type != protocol.TypeHello {
		return fmt.Errorf("first frame must be hello, got %q", m.Type)
	}
	if !docIDRe.MatchString(m.Doc) {
		return errors.New("invalid doc id")
	}
	if !replicaRe.MatchString(m.Replica) {
		return errors.New("invalid replica id")
	}
	c.doc, c.replica = m.Doc, m.Replica
	c.name = m.Name
	if len(c.name) > 64 {
		c.name = c.name[:64]
	}

	lastSeq := m.LastSeq
	return c.hub.withActor(c.doc, func(a *actor) error {
		reply := make(chan error, 1)
		if err := a.do(func() { reply <- a.handleJoin(c, lastSeq) }); err != nil {
			return err
		}
		if err := <-reply; err != nil {
			return err
		}
		c.actor = a
		return nil
	})
}

// enqueue queues a frame without blocking the actor. A client whose queue is
// full is too far behind to be useful: shed it. Reconnection backfills from
// its last applied seq, so no information is lost.
func (c *Client) enqueue(frame []byte) {
	select {
	case c.send <- frame:
	case <-c.done:
	default:
		c.hub.log.Warn("shedding slow client", "doc", c.doc, "replica", c.replica)
		c.close()
	}
}

// fail tells the client why before closing. Delivery is reliable when the
// connection is healthy: close() only signals, and the write pump flushes
// queued frames (this one included) before tearing the socket down.
func (c *Client) fail(msg string) {
	frame := protocol.Encode(protocol.Msg{Type: protocol.TypeError, Msg: msg})
	select {
	case c.send <- frame:
	case <-c.done:
	default:
	}
	c.close()
}

// close requests teardown; safe to call from any goroutine, any number of
// times, and never blocks. The write pump owns the actual conn.Close so it
// can drain in-flight frames first; closing the conn is also what unblocks
// the read pump.
func (c *Client) close() {
	c.once.Do(func() { close(c.done) })
}

func (c *Client) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer ticker.Stop()
	defer c.conn.Close()
	defer c.close() // if we exit on a write error, take the read pump down too
	for {
		select {
		case frame := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.TextMessage, frame); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		case <-c.done:
			// Drain whatever is already queued (e.g. a final error frame),
			// then close the socket.
			for {
				select {
				case frame := <-c.send:
					_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
					if err := c.conn.WriteMessage(websocket.TextMessage, frame); err != nil {
						return
					}
				default:
					return
				}
			}
		}
	}
}
