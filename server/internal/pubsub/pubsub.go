// Package pubsub fans operations and presence out across server instances.
//
// Delivery contract: at-most-once, best-effort. This is deliberate — Redis
// pub/sub (and any broadcast bus) can drop messages on slow consumers or
// reconnects, so the system is designed to never *depend* on the bus for
// correctness. The store is the source of truth; document actors detect
// sequence gaps on every bus message and backfill from the store, plus run a
// periodic anti-entropy poll. The bus only provides low latency.
package pubsub

import (
	"context"
	"sync"
)

type PubSub interface {
	Publish(ctx context.Context, channel string, payload []byte) error
	Subscribe(ctx context.Context, channel string) (Subscription, error)
}

type Subscription interface {
	// C yields payloads. Closed when the subscription ends.
	C() <-chan []byte
	Close() error
}

// Memory is an in-process bus used in single-instance deployments and tests.
// Two Hub instances sharing one Memory bus simulate a multi-instance cluster
// inside a single test binary.
type Memory struct {
	mu   sync.Mutex
	subs map[string][]*memSub
}

type memSub struct {
	bus     *Memory
	channel string
	ch      chan []byte
	closed  bool
}

func NewMemory() *Memory {
	return &Memory{subs: make(map[string][]*memSub)}
}

func (m *Memory) Publish(_ context.Context, channel string, payload []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range m.subs[channel] {
		select {
		case s.ch <- payload:
		default:
			// Slow subscriber: drop, matching real-bus semantics. The
			// subscriber's anti-entropy poll will repair any missed ops.
		}
	}
	return nil
}

func (m *Memory) Subscribe(_ context.Context, channel string) (Subscription, error) {
	s := &memSub{bus: m, channel: channel, ch: make(chan []byte, 1024)}
	m.mu.Lock()
	m.subs[channel] = append(m.subs[channel], s)
	m.mu.Unlock()
	return s, nil
}

func (s *memSub) C() <-chan []byte { return s.ch }

func (s *memSub) Close() error {
	s.bus.mu.Lock()
	defer s.bus.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	subs := s.bus.subs[s.channel]
	for i, other := range subs {
		if other == s {
			s.bus.subs[s.channel] = append(subs[:i], subs[i+1:]...)
			break
		}
	}
	close(s.ch)
	return nil
}
