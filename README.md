# xmip-core-transport-nats-jetstream

NATS JetStream transport: NATS made durable. A stream on the server stores what is published under its subjects, a durable pull consumer keeps its place in that stream, and both outlive the connection that made them, so a Location survives a restart. One message is one Stream, the stream, subject and sequence beside it: `nats-jetstream://server/orders/orders.new?seq=42`. A Receive Location makes sure its stream and consumer exist and pulls a batch; a Send Location publishes and waits for the stream to answer with the sequence it stored the message at. The API (application programming interface) is request and reply on `$JS.API.*` subjects with JSON (JavaScript Object Notation) bodies, over the nats technology's `Client`: its connect, INFO and CONNECT, its lines and its pings. A technology of [xmip-core-transport](https://github.com/xmip-io/xmip-core-transport).

## Publishing and pulling

A Send Location publishes to the subject its `subject` setting names, on the
server its address names: it sends to the empty target
(`Configured::own_target`, `transport::destination::OWN`), which
`transport::destination::on_server` reads as that subject. A target naming
another still wins: `orders.cancel`, `host:4222/orders.cancel` or
`nats-jetstream://host:4222/orders.cancel` (ADR-0064, amendment 2026-11-10).
It publishes on a connection kept per server (`transport::Pool`), and every
publish waits for the stream's acknowledgement: no answer means no stream
took it, and that is retryable.

A Receive Location pulls on a connection kept the same way, the stream and
consumer made sure of once, on its first receive. Each receive pulls one
batch, no more than `batch` and the room the runtime gives it; a pull that
expires is silent, and the timeout ends the batch.

## Acknowledgement

A pulled message is acknowledged after the runtime's whole receive cycle,
never as it is pulled: `+ACK` to its acknowledgement subject when the cycle
accepted it; `+TERM` when it refused it, so the server stops delivering it
without counting it processed; and `-NAK` when the cycle failed, so the server
delivers it again at once. Each is flushed, one PING and PONG. Where the
server closed the pulling connection meanwhile, none is opened for the
answer: the server delivers again, after the consumer's ack wait, what was
not answered. `Session` reports a `-NAK` as `Event::Naked` and a `+TERM` as
`Event::Termed`.

## The deduplication key

A keyed send (the key `Transport::send_from` is handed, `Outgoing::key`) publishes with headers, an HPUB through the nats technology's `wire::Line::HPub`, carrying the Journey's identifier as `Nats-Msg-Id` (`api::MSG_ID`), the same on every attempt on one Journey. A stream that holds a message under that id within its duplicate window stores nothing and acknowledges the first one's sequence, `"duplicate": true`; the in-process `Session` does the same. The publishing connection says `headers` in its CONNECT (`JetStream::publishing`); a consumer's does not, and is delivered messages without them. An unkeyed `send` is a plain PUB.

## Security

- **The wire.** Clear on receive and on send: neither this crate nor the
  nats technology under it links TLS (Transport Layer Security).
- **What it presents.** Nothing: the nats technology's CONNECT names no user,
  token or key, so a JetStream Location naming a secret is refused as its
  node starts.
- **Not spoken yet.** As for core NATS: TLS, and a token, a user's password
  or an NKey; a server that demands one refuses Xmip (open problem 278).

## The declaration

`src/declaration.rs` declares the settings and the scheme `nats-jetstream`, which `Configured` reads; the crate builds with its `declaration` feature alone, as the capability's guide says: [The declaration](https://github.com/xmip-io/xmip-core-transport/blob/main/doc/adding-a-transport.md#the-declaration). `name` is the nats technology's (`nats::declaration::NAME`), taken by that crate's own `declaration` feature; the defaults of `consumer` and `batch` are declared here, and the code takes them from here.

| setting | side | default | what it sets |
| --- | --- | --- | --- |
| `stream` | receive | required | the stream made sure of and pulled from |
| `subject` | both | required | the subject the stream covers; a send's when its target names none |
| `consumer` | receive | `xmip` | the durable consumer pulled as; one name, one place |
| `batch` | receive | 10 | the most messages one receive pulls |
| `name` | both | `xmip` | the name presented to the server in CONNECT |
| `timeout` | both | optional | the wait on a stalled server; a quiet one ends a batch |

## Verification

The included workflow is manual-only and calls the versioned shared workflow at
`xmip-io/.github@v1`.
