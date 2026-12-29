package events

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/redis/go-redis/v9"
)

const DefaultChannel = "av1an-cluster:events"

// Bus broadcasts cluster state-change events to SSE clients and listeners.
type Bus interface {
	Publish(ctx context.Context, event string) error
	Subscribe(ctx context.Context) (<-chan string, func(), error)
	Close() error
}

// MemoryBus is an in-process non-blocking fan-out event bus.
type MemoryBus struct {
	mu      sync.Mutex
	closed  bool
	clients map[chan string]struct{}
}

var _ Bus = (*MemoryBus)(nil)

func NewMemoryBus() *MemoryBus {
	return &MemoryBus{
		clients: make(map[chan string]struct{}),
	}
}

func (b *MemoryBus) Publish(_ context.Context, event string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return errors.New("event bus closed")
	}
	for ch := range b.clients {
		select {
		case ch <- event:
		default:
		}
	}
	return nil
}

func (b *MemoryBus) Subscribe(_ context.Context) (<-chan string, func(), error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, nil, errors.New("event bus closed")
	}
	ch := make(chan string, 16)
	b.clients[ch] = struct{}{}
	unsub := func() {
		b.mu.Lock()
		if _, ok := b.clients[ch]; ok {
			delete(b.clients, ch)
			close(ch)
		}
		b.mu.Unlock()
	}
	return ch, unsub, nil
}

func (b *MemoryBus) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	b.closed = true
	for ch := range b.clients {
		close(ch)
		delete(b.clients, ch)
	}
	return nil
}

// RedisBus implements Bus over Valkey/Redis Pub/Sub.
type RedisBus struct {
	client  *redis.Client
	channel string
}

var _ Bus = (*RedisBus)(nil)

func normalizeRedisURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	switch {
	case strings.HasPrefix(trimmed, "valkeys://"):
		return "rediss://" + strings.TrimPrefix(trimmed, "valkeys://")
	case strings.HasPrefix(trimmed, "valkey://"):
		return "redis://" + strings.TrimPrefix(trimmed, "valkey://")
	default:
		return trimmed
	}
}

func NewRedisBus(rawURL, channel string) (*RedisBus, error) {
	norm := normalizeRedisURL(rawURL)
	if norm == "" {
		return nil, errors.New("redis/valkey url is required")
	}
	opts, err := redis.ParseURL(norm)
	if err != nil {
		return nil, fmt.Errorf("parse event bus url: %w", err)
	}
	if strings.TrimSpace(channel) == "" {
		channel = DefaultChannel
	}
	client := redis.NewClient(opts)
	return &RedisBus{
		client:  client,
		channel: channel,
	}, nil
}

func (r *RedisBus) Ping(ctx context.Context) error {
	return r.client.Ping(ctx).Err()
}

func (r *RedisBus) Publish(ctx context.Context, event string) error {
	return r.client.Publish(ctx, r.channel, event).Err()
}

func (r *RedisBus) Subscribe(ctx context.Context) (<-chan string, func(), error) {
	sub := r.client.Subscribe(ctx, r.channel)
	if _, err := sub.Receive(ctx); err != nil {
		_ = sub.Close()
		return nil, nil, err
	}

	out := make(chan string, 16)
	done := make(chan struct{})
	var once sync.Once
	cancel := func() {
		once.Do(func() {
			close(done)
			_ = sub.Close()
		})
	}

	go func() {
		defer close(out)
		msgCh := sub.Channel()
		for {
			select {
			case <-ctx.Done():
				cancel()
				return
			case <-done:
				return
			case msg, ok := <-msgCh:
				if !ok {
					return
				}
				select {
				case out <- msg.Payload:
				default:
				}
			}
		}
	}()

	return out, cancel, nil
}

func (r *RedisBus) Close() error {
	return r.client.Close()
}
