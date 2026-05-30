# RabbitCore

A from-scratch, **single-node AMQP 0-9-1 broker in pure Ruby stdlib**, built
strictly test-first to *understand RabbitMQ's core mechanisms by rebuilding
them*: the wire protocol, exchanges, queues, bindings, routing, consumer
delivery, and acknowledgements.

The success criterion is interoperability with a **real, unmodified
[`bunny`](https://github.com/ruby-amqp/bunny) client**: the broker runs in a
Docker container, and a separate plain-Ruby app using `bunny` connects,
declares exchanges/queues, publishes, and consumes with acks. Because `bunny`
speaks AMQP 0-9-1, this requires implementing the *real* AMQP 0-9-1 wire
protocol (the subset `bunny` uses), not a toy protocol.

## Learning method

For each mechanism we first state **RabbitMQ's guarantee/semantics and why**,
then build the smallest thing that satisfies it, **red → green → refactor**.
Protocol work is reverse-engineered from two sources of truth:

- **`amqp0-9-1.xml`** — the machine-readable AMQP spec (class/method/field
  definitions): the codec's source of truth for field order and types.
- **`amq-protocol`** (the pure-Ruby serializer `bunny` uses) — run *out of
  band* in `reference/` to emit golden byte dumps of the exact frames `bunny`
  sends, which become byte-for-byte fixtures in our specs. The broker itself
  never depends on it.

## Dependencies

The **broker uses only the Ruby standard library** (`socket`, `io`, `pack`/
`unpack`). The only gems are `rspec` (tests) and `rake` (build) — no runtime
dependencies. Ruby is pinned to 3.4.4 (`.ruby-version`); `Data.define` (3.2+)
is used for value objects.

```
bundle install
bundle exec rspec      # run the test suite
bundle exec rake       # same, via the default task
```

## Build order (milestones)

| #  | Milestone                | Gate |
|----|--------------------------|------|
| 0  | Repo bootstrap           |      |
| 1  | Frame codec + AMQP types |      |
| 2  | Connection handshake     | **A** bunny connects, channel opens |
| 3  | Channels                 |      |
| 4  | Topology (exch/queue/bind) |    |
| 5  | Publish path + routing   |      |
| 6  | Consume path             | **B** bunny Get + Consume both receive |
| 7  | Acks & delivery          | **C** manual ack; redelivery on disconnect |
| 8  | Containerize             |      |
| 9  | bunny client harness     | **final** end-to-end pass/fail |

## Documentation

- [docs/protocol.md](docs/protocol.md) — the AMQP 0-9-1 wire reference as
  implemented: framing, primitive types, field tables, the class/method
  registry, content-header property flags, routing rules, reply codes.
- [docs/architecture.md](docs/architecture.md) — object model, data flow, the
  connection/channel state machines, and the concurrency/locking design.

## Running the broker

Pure stdlib, so no bundler is needed at runtime:

```bash
bin/rabbit_core                      # listen on 0.0.0.0:5672 (guest/guest, vhost "/")
RABBIT_CORE_PORT=5673 bin/rabbit_core

# or in a container
docker compose up --build            # EXPOSE 5672
```

## Proving it (acceptance gates)

Each gate runs a real, unmodified `bunny` client against the broker. Run them
*outside* bundler so the system `bunny` gem is visible:

```bash
ruby -Ilib acceptance/gate_a_connect.rb   # A: handshake + channel.open
ruby -Ilib acceptance/gate_b_consume.rb   # B: basic.get + basic.consume both receive
ruby -Ilib acceptance/gate_c_acks.rb      # C: manual ack + redelivery on disconnect
ruby -Ilib acceptance/publish_check.rb    # topic routing across keys
```

The **final** end-to-end test lives in a separate plain-Ruby project,
`rabbitmq_core_client_test` (its own repo): start the broker (container or
`bin/rabbit_core`), then `bundle exec ruby bin/acceptance` there.

The `reference/` scripts (`dump_frames.rb`, `dump_methods.rb`, `dump_content.rb`)
regenerate the golden byte fixtures from `amq-protocol` and are run by hand;
the broker never depends on them.

## Simplifications vs. real RabbitMQ

This is a **learning broker**. Every deliberate divergence from production
RabbitMQ is listed here so nothing is hidden:

| Area | RabbitCore | Real RabbitMQ |
|------|-----------|---------------|
| Nodes | Single process, single node | Clustering, partitions, Raft (quorum queues) |
| Storage | In-memory queues & messages | Durable message store, segments, indices on disk |
| Durability | *(stretch)* none initially | `durable` queues/exchanges + `persistent` messages survive restart |
| Auth | `PLAIN` only, accepts `guest/guest` | PLAIN/AMQPLAIN/EXTERNAL/RABBIT-CR-DEMO, users, permissions, vhost ACLs |
| Vhosts | Single implicit `/` | Many vhosts with isolation |
| Heartbeats | Negotiated to 0 (disabled); still parses heartbeat frames | Enforced; drops dead peers |
| Confirms / Tx | Not implemented | `confirm.select` publisher confirms, `tx.*` transactions |
| TLS | None | TLS listeners |
| Flow control | None | Credit-based flow, memory/disk alarms, `channel.flow` |
| Exchange types | direct, fanout, topic | + headers, + plugins (consistent-hash, etc.) |
| Exchange-to-exchange | Not implemented | `e2e` bindings |
| Queue features | Basic FIFO, prefetch, requeue | TTL, max-length, lazy, priority, DLX, quorum/stream |
| Dead-lettering | *(stretch)* | Full DLX routing |
| Concurrency | One thread per connection | Highly concurrent Erlang processes |
| Method coverage | Only the subset `bunny` exercises | Full AMQP 0-9-1 + RabbitMQ extensions |

Each milestone also states its local simplifications inline in the specs and
source.

## Layout

```
bin/rabbit_core                   # broker entrypoint
lib/rabbit_core.rb                # module + stdlib autoloads
lib/rabbit_core/
  protocol/                       # wire layer: encoder, decoder, table, frame,
                                  #   method registry, content header, constants
  transport.rb  server.rb         # sockets + accept loop
  connection.rb channel.rb        # per-connection + per-channel state machines
  broker.rb exchange.rb queue.rb  # registry, routing, FIFO queues
  consumer.rb binding.rb message.rb result.rb topic_matcher.rb
spec/                             # red→green→refactor, one concept at a time
acceptance/                       # real-bunny gate scripts (A, B, C, routing)
reference/                        # out-of-band byte dumps from amq-protocol (not a broker dep)
Dockerfile  docker-compose.yml
```
