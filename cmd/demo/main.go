package main

import (
	"context"
	"fmt"
	"log"

	"baikai/broker"
)

func main() {
	ctx := context.Background()
	b := broker.New[string]()
	pub := broker.NewPublisher(b)

	next := 0
	publishFive := func() {
		for range 5 {
			next++
			if _, err := pub.Publish(fmt.Sprintf("message %d", next)); err != nil {
				log.Fatal(err)
			}
		}
	}

	publishFive()

	sub1 := broker.NewSubscriber(b, printer("subscriber-1"))
	sub1.Subscribe(ctx)
	// A second Subscribe is a no-op.
	sub1.Subscribe(ctx)

	publishFive()

	sub2 := broker.NewSubscriber(b, printer("subscriber-2"))
	sub2.Subscribe(ctx)

	b.Close()
	<-sub1.Done()
	<-sub2.Done()
}

func printer(name string) broker.Handler[string] {
	return func(m broker.Message[string]) {
		fmt.Printf("[%s] offset=%d payload=%q\n", name, m.Offset, m.Payload)
	}
}
