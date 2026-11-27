# Baikai

An in-memory publish-subscribe message broker in Go.

## Run

You need Go 1.26 or later.

```sh
go run ./cmd/demo 
go test -race ./... 
```

## Assumptions

- Each subscriber consumes each message once.
- Each new subscriber starts at offset 0. Subscriber 2 subscribes after the last publish and still gets all 10 messages.

## Design

```text
                 Subscriber 1 (offset 3)
                 │
                 ▼
   ┌───┬───┬───┬───┬───┬───┐
   │ 0 │ 1 │ 2 │ 3 │ 4 │ … │ ◄── Publisher appends
   └───┴───┴───┴───┴───┴───┘
         ▲
         │
         Subscriber 2 (offset 1)
```

- The broker keeps every message, so a late subscriber still gets the full history. The log uses more memory, because it never deletes a message.
- Each subscriber reads the log in its own goroutine. A `notify` channel wakes the subscriber on each publish.
- Handlers run outside the broker lock. A slow subscriber does not block publishers or other subscribers.
- `Broker[T]` is generic and accepts any message type.
- `Close` rejects new messages. Each subscriber reads to the end of the log and then stops.
