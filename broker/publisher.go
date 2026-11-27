package broker

type Publisher[T any] struct {
	broker *Broker[T]
}

func NewPublisher[T any](b *Broker[T]) *Publisher[T] {
	return &Publisher[T]{broker: b}
}

func (p *Publisher[T]) Publish(payload T) (Message[T], error) {
	return p.broker.append(payload)
}
