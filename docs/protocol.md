# AMQP 0-9-1 wire protocol — RabbitCore reference

The subset of the AMQP 0-9-1 wire protocol RabbitCore implements, captured
byte-for-byte from two sources of truth: the machine-readable spec
(`amqp0-9-1.xml`) for field order/types, and `amq-protocol` (the pure-Ruby
serializer `bunny` uses) run out-of-band as a byte oracle. The `reference/`
scripts regenerate every golden fixture; the broker itself depends on neither.

## Connection bootstrap

A client opens with an 8-byte **protocol header** (not a frame):

```
"AMQP" 0x00 0x00 0x09 0x01      # literal "AMQP" + 0,0,9,1
```

If the server doesn't speak that version it replies with its own header and
closes. Otherwise everything after is **frames**.

## Frame framing

Every frame has the same envelope; the trailing `0xCE` is mandatory and the
single most common cause of "bunny silently hangs" if you get it wrong.

```
+--------+-----------+-----------+  +-----------+  +-----------+
|  type  |  channel  |   size    |  |  payload  |  | frame-end |
| 1 byte | 2 (u16BE) | 4 (u32BE) |  |  size B   |  |   0xCE    |
+--------+-----------+-----------+  +-----------+  +-----------+
```

| frame type | id | payload |
|---|---|---|
| method    | 1 | `class-id`(u16) `method-id`(u16) + typed arguments |
| header    | 2 | `class-id`(u16) `weight`(u16=0) `body-size`(u64) `property-flags`(u16) + properties |
| body      | 3 | raw message bytes (split across frames at `frame-max − 8`) |
| heartbeat | 8 | empty, channel 0 |

Channel `0` is the connection itself; channels `1..N` are independent,
ordered conversations multiplexed over the one TCP socket.

## Primitive types

All integers are big-endian (network order). Implemented in
`Protocol::Encoder` / `Protocol::Decoder`.

| type | bytes | `Array#pack` |
|---|---|---|
| octet | 1 | `C` |
| short | 2 | `n` |
| long | 4 | `N` |
| longlong | 8 | `Q>` |
| shortstr | 1-byte length + bytes (≤255) | `C` + raw |
| longstr | 4-byte length + bytes | `N` + raw |
| bit | packed **LSB-first** into octets; flushed before the next non-bit field | — |
| timestamp | 8 (POSIX seconds) | `Q>` |
| field table | see below | — |

## Field tables — the silent-failure zone

A nested key/value map (Connection.Start peer-properties, `*.Declare`
arguments). One wrong byte and the peer closes the connection with no useful
error.

```
table   = u32 byte-length of body, then entries
entry   = u8 key-length, key bytes, 1-byte type tag, value
```

RabbitMQ's type tags (not the original 0-9-1 set) — implemented in
`Protocol::Table`:

| tag | meaning | tag | meaning |
|---|---|---|---|
| `S` | long string | `t` | boolean (1 byte) |
| `I`/`i` | int32 signed/unsigned | `b`/`B` | int8 signed/unsigned |
| `l` | int64 signed | `s`/`u` | int16 signed/unsigned |
| `f`/`d` | float32 / float64 | `T` | timestamp |
| `F` | nested table | `A` | array |
| `V` | void (nil) | `D` | decimal |

Ruby `Integer` encodes as `l`; `Hash` as `F`; `nil` as `V`. (`bunny` sends a
`connection_name => nil` field — a real-world `V` you must decode.)

## Classes and methods implemented

| class | id | methods (the subset `bunny` drives) |
|---|---|---|
| connection | 10 | start/start-ok, tune/tune-ok, open/open-ok, close/close-ok |
| channel | 20 | open/open-ok, close/close-ok |
| exchange | 40 | declare/declare-ok |
| queue | 50 | declare/declare-ok, bind/bind-ok |
| basic | 60 | publish, get/get-ok/get-empty, consume/consume-ok, cancel/cancel-ok, deliver, qos/qos-ok, ack, reject, nack |

Methods are a **declarative registry** (`Protocol::Method::SPECS`) — one row
per method giving its `(class-id, method-id)` and an ordered `[field, type]`
list. A single generic codec drives off it (`public_send(type)`), so adding a
method is adding a row. The method-id within a class is the value from the
spec (e.g. `queue.declare` = class 50, method 10).

## Content header — property flags

For content-bearing methods (`basic.publish`, `basic.deliver`, `basic.get-ok`)
a header frame carries the body size and message properties. The
`property-flags` u16 has one bit per present property, **MSB first**: flag for
property *i* is `1 << (15 − i)`.

| # | property | type | flag |
|---|---|---|---|
| 0 | content_type | shortstr | `0x8000` |
| 1 | content_encoding | shortstr | `0x4000` |
| 2 | headers | table | `0x2000` |
| 3 | delivery_mode | octet (2 = persistent) | `0x1000` |
| 4 | priority | octet | `0x0800` |
| 5 | correlation_id | shortstr | `0x0400` |
| 6 | reply_to | shortstr | `0x0200` |
| 7 | expiration | shortstr | `0x0100` |
| 8 | message_id | shortstr | `0x0080` |
| 9 | timestamp | timestamp | `0x0040` |
| 10 | type | shortstr | `0x0020` |
| 11 | user_id | shortstr | `0x0010` |
| 12 | app_id | shortstr | `0x0008` |
| 13 | cluster_id | shortstr | `0x0004` |

(All 14 fit one flags short; the continuation-flag chain — bit 0 — is unused
for Basic and not implemented.)

## Routing rules

| exchange type | a message with routing key `k` goes to … |
|---|---|
| direct | queues bound with binding key exactly `k` |
| fanout | every bound queue (key ignored) |
| topic | queues whose pattern matches `k`; `*` = one word, `#` = zero or more words (dot-separated) |
| default (`""`) | the queue whose name equals `k` (implicit binding by name) |

## Reply codes used

| code | name | raised when |
|---|---|---|
| 200 | reply-success | normal close |
| 404 | not-found | declare/bind/consume references a missing queue or exchange |
| 405 | resource-locked | (reserved) |
| 406 | precondition-failed | inequivalent redeclare of an existing exchange/queue |
| 403 | access-refused | binding to the default exchange |
| 503 | command-invalid | unsupported exchange type; method on the wrong channel |
| 504 | channel-error | method on an unopened / already-open channel |
| 505 | unexpected-frame | content frame with no preceding publish |
| 540 | not-implemented | a method outside the implemented subset |

Soft errors (404/406/403…) close just the **channel** (`channel.close`); hard
errors close the whole **connection** (`connection.close`).
