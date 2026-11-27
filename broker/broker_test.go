package broker_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"

	"baikai/broker"
)

type recorder[T any] struct {
	mu  sync.Mutex
	got []broker.Message[T]
}

func (r *recorder[T]) handle(m broker.Message[T]) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, m)
}

func (r *recorder[T]) messages() []broker.Message[T] {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.got)
}

func (r *recorder[T]) payloads() []T {
	var out []T
	for _, m := range r.messages() {
		out = append(out, m.Payload)
	}
	return out
}

func publishAll[T any](t *testing.T, p *broker.Publisher[T], payloads ...T) {
	t.Helper()
	for _, payload := range payloads {
		if _, err := p.Publish(payload); err != nil {
			t.Fatalf("Publish(%v): %v", payload, err)
		}
	}
}

func TestSubscribersJoiningAtDifferentTimesReceiveTheWholeLogInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := broker.New[string]()
		pub := broker.NewPublisher(b)
		var rec1, rec2 recorder[string]

		publishAll(t, pub, "m1", "m2", "m3", "m4", "m5")
		sub1 := broker.NewSubscriber(b, rec1.handle)
		sub1.Subscribe(t.Context())
		publishAll(t, pub, "m6", "m7", "m8", "m9", "m10")
		sub2 := broker.NewSubscriber(b, rec2.handle)
		sub2.Subscribe(t.Context())
		b.Close()
		<-sub1.Done()
		<-sub2.Done()

		want := []string{"m1", "m2", "m3", "m4", "m5", "m6", "m7", "m8", "m9", "m10"}
		if got := rec1.payloads(); !slices.Equal(got, want) {
			t.Errorf("subscriber 1 got %v, want %v", got, want)
		}
		if got := rec2.payloads(); !slices.Equal(got, want) {
			t.Errorf("subscriber 2 got %v, want %v", got, want)
		}
	})
}

func TestSubscribeTwiceDeliversEachMessageOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := broker.New[string]()
		pub := broker.NewPublisher(b)
		var rec recorder[string]
		publishAll(t, pub, "a", "b", "c")

		sub := broker.NewSubscriber(b, rec.handle)
		sub.Subscribe(t.Context())
		sub.Subscribe(t.Context())
		b.Close()
		<-sub.Done()

		if got, want := rec.payloads(), []string{"a", "b", "c"}; !slices.Equal(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
	})
}

func TestIdleSubscriberReceivesMessagesPublishedAfterItSubscribes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := broker.New[string]()
		pub := broker.NewPublisher(b)
		var rec recorder[string]
		sub := broker.NewSubscriber(b, rec.handle)
		sub.Subscribe(t.Context())
		synctest.Wait()

		publishAll(t, pub, "live")
		synctest.Wait()

		if got, want := rec.payloads(), []string{"live"}; !slices.Equal(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
		if got := sub.Offset(); got != 1 {
			t.Errorf("Offset() = %d, want 1", got)
		}
	})
}

func TestPublishAfterCloseReturnsErrClosed(t *testing.T) {
	b := broker.New[string]()
	pub := broker.NewPublisher(b)
	b.Close()

	_, err := pub.Publish("late")

	if !errors.Is(err, broker.ErrClosed) {
		t.Errorf("Publish after Close: got error %v, want %v", err, broker.ErrClosed)
	}
}

func TestCanceledSubscriberStopsAndReceivesNothingMore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := broker.New[string]()
		pub := broker.NewPublisher(b)
		ctx, cancel := context.WithCancel(t.Context())
		var rec recorder[string]
		sub := broker.NewSubscriber(b, rec.handle)
		sub.Subscribe(ctx)
		synctest.Wait()

		cancel()
		<-sub.Done()
		publishAll(t, pub, "after cancel")
		synctest.Wait()

		if got := rec.payloads(); len(got) != 0 {
			t.Errorf("canceled subscriber received %v", got)
		}
	})
}

func TestBlockedSubscriberDoesNotBlockPublisherOrOtherSubscribers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const total = 100
		b := broker.New[int]()
		pub := broker.NewPublisher(b)
		release := make(chan struct{})
		blocked := broker.NewSubscriber(b, func(broker.Message[int]) { <-release })
		var rec1, rec2 recorder[int]
		free1 := broker.NewSubscriber(b, rec1.handle)
		free2 := broker.NewSubscriber(b, rec2.handle)
		blocked.Subscribe(t.Context())
		free1.Subscribe(t.Context())
		free2.Subscribe(t.Context())

		for i := range total {
			publishAll(t, pub, i)
		}
		synctest.Wait()

		if got := free1.Offset(); got != total {
			t.Errorf("free subscriber 1 handled %d messages, want %d", got, total)
		}
		if got := free2.Offset(); got != total {
			t.Errorf("free subscriber 2 handled %d messages, want %d", got, total)
		}
		if got := blocked.Offset(); got != 0 {
			t.Errorf("blocked subscriber handled %d messages, want 0", got)
		}

		close(release)
		b.Close()
		<-blocked.Done()
		if got := blocked.Offset(); got != total {
			t.Errorf("released subscriber handled %d messages, want %d", got, total)
		}
	})
}

func TestConcurrentPublishersAndSubscribersAgreeOnOneOrder(t *testing.T) {
	const publishers, perPublisher, subscribers = 10, 1000, 16
	type event struct{ publisher, seq int }

	b := broker.New[event]()
	recs := make([]*recorder[event], subscribers)
	subs := make([]*broker.Subscriber[event], subscribers)
	for i := range subscribers {
		recs[i] = &recorder[event]{}
		subs[i] = broker.NewSubscriber(b, recs[i].handle)
		subs[i].Subscribe(t.Context())
	}

	var wg sync.WaitGroup
	for p := range publishers {
		pub := broker.NewPublisher(b)
		wg.Go(func() {
			for seq := range perPublisher {
				if _, err := pub.Publish(event{publisher: p, seq: seq}); err != nil {
					t.Errorf("Publish: %v", err)
					return
				}
			}
		})
	}
	wg.Wait()
	b.Close()
	for _, s := range subs {
		<-s.Done()
	}

	first := recs[0].messages()
	if len(first) != publishers*perPublisher {
		t.Fatalf("got %d messages, want %d", len(first), publishers*perPublisher)
	}
	nextSeq := make([]int, publishers)
	for i, m := range first {
		if m.Offset != i {
			t.Fatalf("message %d has offset %d, want %d", i, m.Offset, i)
		}
		e := m.Payload
		if e.seq != nextSeq[e.publisher] {
			t.Fatalf("publisher %d: got seq %d, want %d", e.publisher, e.seq, nextSeq[e.publisher])
		}
		nextSeq[e.publisher]++
	}
	for i, rec := range recs[1:] {
		if !slices.Equal(rec.messages(), first) {
			t.Errorf("subscriber %d saw a different order from subscriber 0", i+1)
		}
	}
}

func TestBrokerCarriesStructPayloads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type orderPlaced struct {
			ID     string
			Amount int
		}
		b := broker.New[orderPlaced]()
		pub := broker.NewPublisher(b)
		var rec recorder[orderPlaced]
		want := []orderPlaced{{ID: "ord-1", Amount: 500}, {ID: "ord-2", Amount: 1200}}
		publishAll(t, pub, want...)

		sub := broker.NewSubscriber(b, rec.handle)
		sub.Subscribe(t.Context())
		b.Close()
		<-sub.Done()

		if got := rec.payloads(); !slices.Equal(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
	})
}
