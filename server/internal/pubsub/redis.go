package pubsub

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// Redis adapts go-redis pub/sub to the PubSub interface. Used when multiple
// server instances must fan out to each other; see the package comment for
// why its at-most-once delivery is acceptable.
type Redis struct {
	client *redis.Client
}

func NewRedis(ctx context.Context, addr string) (*Redis, error) {
	client := redis.NewClient(&redis.Options{Addr: addr})
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("pubsub: ping redis: %w", err)
	}
	return &Redis{client: client}, nil
}

func (r *Redis) Publish(ctx context.Context, channel string, payload []byte) error {
	return r.client.Publish(ctx, channel, payload).Err()
}

func (r *Redis) Subscribe(ctx context.Context, channel string) (Subscription, error) {
	ps := r.client.Subscribe(ctx, channel)
	// Wait for the subscription to be confirmed so callers can rely on
	// "subscribe, then load from store" to not miss messages in between.
	if _, err := ps.Receive(ctx); err != nil {
		_ = ps.Close()
		return nil, fmt.Errorf("pubsub: subscribe %s: %w", channel, err)
	}
	s := &redisSub{ps: ps, ch: make(chan []byte, 1024)}
	go s.pump()
	return s, nil
}

func (r *Redis) Close() error { return r.client.Close() }

type redisSub struct {
	ps *redis.PubSub
	ch chan []byte
}

func (s *redisSub) pump() {
	defer close(s.ch)
	for msg := range s.ps.Channel() {
		s.ch <- []byte(msg.Payload)
	}
}

func (s *redisSub) C() <-chan []byte { return s.ch }
func (s *redisSub) Close() error     { return s.ps.Close() }
