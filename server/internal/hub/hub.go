// Package hub hosts live documents. Each active document is owned by one
// actor goroutine per server instance; all CRDT mutation, persistence, and
// fan-out for that document on that instance flows through the actor's
// mailbox, eliminating data races by construction (no locks around the CRDT).
//
// Correctness invariants maintained by the actor:
//
//  1. Persist before apply, apply before broadcast. An op is (a) validated
//     against the actor's state, (b) appended to the store — which assigns
//     its dense sequence number — then (c) applied to the in-memory replica,
//     then (d) broadcast. The in-memory state is therefore always exactly
//     the fold of the log prefix [1, applied]: snapshots taken at `applied`
//     are correct by construction, and a crash at any point loses nothing
//     that was acknowledged (the echo a client treats as durability ack is
//     only sent after the store commit).
//
//  2. Dense application. Ops are applied in sequence order with no gaps.
//     Because sequence allocation is serialized per document and monotone in
//     commit time, an op's causal dependencies always have smaller seqs, so
//     in-order application never defers (the CRDT's pending buffer is a
//     client-side and defense-in-depth mechanism, not something the server
//     relies on).
//
//  3. The bus is an optimization, never a dependency. Cross-instance fan-out
//     uses pub/sub, but every bus delivery is gap-checked against `applied`
//     and missing ranges are fetched from the store; a periodic anti-entropy
//     poll bounds staleness even if the bus drops everything.
package hub

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/yajatmishra/crdt-collab/server/internal/pubsub"
	"github.com/yajatmishra/crdt-collab/server/internal/store"
)

// Config tunes hub behavior; zero values select production defaults.
type Config struct {
	// SnapshotEvery is the number of applied ops between snapshots.
	SnapshotEvery int
	// IdleTimeout retires a document actor after it has had no clients for
	// this long (flushing a final snapshot).
	IdleTimeout time.Duration
	// PollInterval is the anti-entropy interval: how often an active actor
	// reconciles with the store even if the bus is silent.
	PollInterval time.Duration
	// SendBuffer is the per-client outbound queue length. A client that
	// falls further behind than this is disconnected; on reconnect it
	// backfills from its last seq, so shedding never loses data.
	SendBuffer int
	// PresenceTTL expires peers that stop heartbeating.
	PresenceTTL time.Duration
	// StoreTimeout bounds individual store calls made by actors.
	StoreTimeout time.Duration
	// Logger defaults to slog.Default().
	Logger *slog.Logger
}

func (c Config) withDefaults() Config {
	if c.SnapshotEvery <= 0 {
		c.SnapshotEvery = 200
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = 2 * time.Minute
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 30 * time.Second
	}
	if c.SendBuffer <= 0 {
		c.SendBuffer = 256
	}
	if c.PresenceTTL <= 0 {
		c.PresenceTTL = 60 * time.Second
	}
	if c.StoreTimeout <= 0 {
		c.StoreTimeout = 10 * time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

var (
	errRetired = errors.New("hub: document actor retired")
	ErrClosed  = errors.New("hub: closed")
)

type Hub struct {
	store    store.Store
	bus      pubsub.PubSub
	cfg      Config
	instance string // distinguishes our own bus messages from other instances'
	log      *slog.Logger

	mu     sync.Mutex
	docs   map[string]*actor
	closed bool
}

func New(st store.Store, bus pubsub.PubSub, cfg Config) *Hub {
	cfg = cfg.withDefaults()
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("hub: cannot read entropy: " + err.Error())
	}
	return &Hub{
		store:    st,
		bus:      bus,
		cfg:      cfg,
		instance: hex.EncodeToString(b[:]),
		log:      cfg.Logger,
		docs:     make(map[string]*actor),
	}
}

// Instance returns this hub's unique id (used in tests and diagnostics).
func (h *Hub) Instance() string { return h.instance }

// actor returns the running actor for doc, starting one if needed. Callers
// must be prepared for errRetired from subsequent actor calls (the actor can
// retire between lookup and use) and retry.
func (h *Hub) actor(doc string) (*actor, error) {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil, ErrClosed
	}
	if a, ok := h.docs[doc]; ok {
		h.mu.Unlock()
		<-a.ready
		if a.loadErr != nil {
			return nil, a.loadErr
		}
		return a, nil
	}
	a := newActor(h, doc)
	h.docs[doc] = a
	h.mu.Unlock()

	go a.start()
	<-a.ready
	if a.loadErr != nil {
		h.unregister(a)
		return nil, a.loadErr
	}
	return a, nil
}

func (h *Hub) unregister(a *actor) {
	h.mu.Lock()
	if h.docs[a.doc] == a {
		delete(h.docs, a.doc)
	}
	h.mu.Unlock()
}

// withActor runs fn inside doc's actor goroutine, transparently retrying if
// the actor retires between lookup and dispatch.
func (h *Hub) withActor(doc string, fn func(a *actor) error) error {
	for attempt := 0; attempt < 5; attempt++ {
		a, err := h.actor(doc)
		if err != nil {
			return err
		}
		err = fn(a)
		if errors.Is(err, errRetired) {
			continue
		}
		return err
	}
	return fmt.Errorf("hub: doc %q kept retiring during dispatch", doc)
}

// Text returns the current materialized document (debug/read API).
func (h *Hub) Text(doc string) (string, uint64, error) {
	var text string
	var seq uint64
	err := h.withActor(doc, func(a *actor) error {
		reply := make(chan error, 1)
		if err := a.do(func() {
			if a.stopped {
				reply <- errRetired
				return
			}
			text, seq = a.crdt.Text(), a.applied
			reply <- nil
		}); err != nil {
			return err
		}
		return <-reply
	})
	return text, seq, err
}

// Close retires every actor (flushing final snapshots) and rejects new work.
func (h *Hub) Close() {
	h.mu.Lock()
	h.closed = true
	actors := make([]*actor, 0, len(h.docs))
	for _, a := range h.docs {
		actors = append(actors, a)
	}
	h.mu.Unlock()

	for _, a := range actors {
		<-a.ready
		if a.loadErr != nil {
			continue
		}
		_ = a.do(func() { a.quitting = true })
		<-a.loopDone
	}
}

func (h *Hub) storeCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), h.cfg.StoreTimeout)
}
