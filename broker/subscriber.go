package broker

import (
	"context"
	"sync/atomic"
)

type Handler[T any] func(Message[T])

type Subscriber[T any] struct {
	broker     *Broker[T]
	handle     Handler[T]
	subscribed atomic.Bool
	offset     atomic.Int64
	done       chan struct{}
}

func NewSubscriber[T any](b *Broker[T], handle Handler[T]) *Subscriber[T] {
	return &Subscriber[T]{broker: b, handle: handle, done: make(chan struct{})}
}

func (s *Subscriber[T]) Subscribe(ctx context.Context) {
	if !s.subscribed.CompareAndSwap(false, true) {
		return
	}
	go s.run(ctx)
}

func (s *Subscriber[T]) Done() <-chan struct{} {
	return s.done
}

func (s *Subscriber[T]) Offset() int {
	return int(s.offset.Load())
}

func (s *Subscriber[T]) run(ctx context.Context) {
	defer close(s.done)
	for {
		batch, wait, closed := s.broker.readFrom(s.Offset())
		for _, msg := range batch {
			if ctx.Err() != nil {
				return
			}
			s.handle(msg)
			s.offset.Add(1)
		}
		if closed {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-wait:
		}
	}
}
