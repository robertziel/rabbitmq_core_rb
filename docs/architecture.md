# RabbitCore architecture

How the pieces fit. The design goal is *clarity over performance* — small,
single-responsibility objects with dependency injection so the protocol logic
is testable without sockets.

## Object graph

```
Server                         accept loop, one thread per connection
  └─ Transport (per socket)    the only code that touches raw IO
       └─ Connection           connection-level state machine, channel mux,
            │                   per-connection write lock
            └─ Channel (1..N)   channel state machine: topology, publish,
                 │              consume, ack; per-channel delivery-tag + unacked
                 └─ Consumer    a push subscription (tag, prefetch, outstanding)

Broker (one, shared by all connections, guarded by a Monitor)
  ├─ Exchange   name, type, bindings; matching_queues(routing_key)
  ├─ Queue      FIFO of messages + round-robin consumers + redelivered set
  └─ Binding    (queue, routing_key, arguments) value object

Protocol (pure functions / value objects, no state)
  Encoder · Decoder · Table · Frame · Method (registry) · Header · Constants
```

## Layers

1. **Protocol** (`lib/rabbit_core/protocol/`) — the wire codec. `Encoder`/
   `Decoder` handle primitive types and bit packing; `Table` the field tables;
   `Frame` the framing + `0xCE`; `Method` the declarative method registry;
   `Header` the content-header property flags. All stateless; see
   [protocol.md](protocol.md).
2. **Transport / Server** — `Transport` adapts a byte-stream IO to
   `read_frame` / `write_frame`; `Server` binds a `TCPServer` and runs each
   accepted socket in its own thread.
3. **Connection / Channel** — the stateful protocol engines (below).
4. **Broker** — the in-memory registry and the routing + delivery engine.

## Data flow

**Inbound:** socket bytes → `Frame.read` → `Connection#handle_frame`. Method
frames are decoded by `Method.decode` and dispatched by channel number:
channel 0 → connection handlers, channel N → `Channel#handle`. Header/body
frames route to the channel's content assembler.

**Publish:** `basic.publish` (method) stashes the destination; the content
header gives body size + properties; body frames accumulate until complete;
the channel builds an immutable `Message` and calls `Broker#publish`, which
routes it to matching queues and enqueues it.

**Deliver:** a queue with consumers hands ready messages to consumers
(round-robin, honouring prefetch). Each delivery is written as
`basic.deliver` + content header + body, stamped with the channel's next
delivery tag, and recorded as unacked (unless auto-ack).

## State machines

Connection (server side):

```
new ─preamble─▶ awaiting_start_ok ─▶ awaiting_tune_ok ─▶ awaiting_open ─▶ open ─▶ closed
   bad header → send our header, close       open: channels may be created
```

Channel: `open → closing → closed`. A broker `Result` error (no such queue,
inequivalent redeclare …) becomes a *channel exception* — the server sends
`channel.close` and waits for `channel.close-ok`; the connection survives.

## Result objects, not exceptions

Broker operations return `Result::Ok(value)` or `Result::Err(code, text)`,
where `code` is an AMQP reply code. The channel turns an `Err` into a
channel/connection exception. Exceptions are reserved for *bugs*, not for
expected protocol outcomes — so "queue not found" is data, not a raise.

## Concurrency & locking

One thread per connection, plus one shared `Broker`. Two lock types:

- **Broker `Monitor`** — guards the registry: exchanges, queues, message
  buffers, consumer lists, prefetch counters.
- **Per-connection write `Monitor`** (reentrant) — serialises *all* writes to
  one socket, because a message published on connection B is delivered to a
  consumer on connection A from **B's thread**.

The invariant that prevents deadlock is a strict lock order: **broker monitor
before write lock, never the reverse.** Concretely, the broker decides
deliveries *under* its monitor (popping messages, incrementing prefetch
counters) and returns a list; the actual socket writes happen *after the
monitor is released*, each taking the target connection's write lock. So we
never hold the broker monitor while writing, and never grab the broker monitor
while holding a write lock.

Redelivery on disconnect works the same way: when a connection's thread tears
down, it first removes its consumers, then asks the broker to requeue its
unacked messages (under the monitor) and re-push them to *other* consumers
(outside it), flagged `redelivered=true`.

## Testability (dependency injection)

- `Connection.new(transport, broker:)` takes both collaborators. A
  `FakeTransport` (in `spec/support`) scripts inbound frames and records
  outbound ones, so the entire handshake / topology / publish / consume / ack
  logic is tested with **zero sockets**.
- `Broker.new(name_generator:)` injects the server-named-queue source so tests
  are deterministic.
- The real `Server` is exercised by the `acceptance/` scripts driving an
  actual `bunny` client over a real socket.

## Where the bodies are buried

`Channel` accumulates responsibilities across milestones (topology → publish →
consume → ack) and is the largest object; `Broker` owns all cross-connection
state and routing. If you read two files, read those. See the
[README](../README.md) for the simplifications vs. real RabbitMQ.
