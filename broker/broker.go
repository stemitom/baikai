package broker

import (
	"errors"
	"sync"
)

var ErrClosed = errors.New("broker: closed")

type Message[T any] struct {
	Offset  int
	Payload T
}

type Broker[T any] struct {
	mu  sync.RWMutex
	log []Message[T]
	// Each append closes and replaces notify, which wakes all waiters
	// without a subscriber list.
	notify chan struct{}
	closed bool
}

func New[T any]() *Broker[T] {
	return &Broker[T]{notify: make(chan struct{})}
}

func (b *Broker[T]) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	close(b.notify)
}

func (b *Broker[T]) append(payload T) (Message[T], error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return Message[T]{}, ErrClosed
	}
	msg := Message[T]{Offset: len(b.log), Payload: payload}
	b.log = append(b.log, msg)
	close(b.notify)
	b.notify = make(chan struct{})
	return msg, nil
}

// The cap hides later appends from the caller.
func (b *Broker[T]) readFrom(offset int) (batch []Message[T], wait <-chan struct{}, closed bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	end := len(b.log)
	return b.log[offset:end:end], b.notify, b.closed
}
