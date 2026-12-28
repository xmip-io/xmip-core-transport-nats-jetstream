#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    warn(clippy::arithmetic_side_effects, clippy::indexing_slicing)
)]

//! Streams that arrive as `JetStream` messages. One message is one Stream,
//! the stream, subject and sequence kept beside it.
//!
//! `JetStream` is NATS made durable: a stream on the server stores what is
//! published under its subjects, a consumer keeps its place in that stream,
//! and both outlive the connection that made them. A Receive Location makes
//! sure its stream and durable pull consumer exist, pulls a batch and hands
//! each message up unacknowledged: after the runtime's receive cycle it is
//! `+ACK`ed when accepted, `+TERM`ed when refused, never to be delivered
//! again, and `-NAK`ed when the cycle failed, for the server to deliver
//! again — a restart resumes from the last acknowledgement. A Send
//! Location publishes and waits for the stream to answer with the sequence
//! it stored the message at; no answer means no stream took it, and that is
//! retryable.
//!
//! It is all core NATS underneath — the API is request and reply on
//! `$JS.API.*` subjects with JSON bodies, and delivery is a MSG whose reply
//! subject is where the acknowledgement goes — so this sits on the nats
//! technology's wire. Headers are not spoken: a pull that expires is silent
//! and the read timeout ends the batch. The login, and Xmip's TLS where
//! the Location asks, are the nats technology's (`nats::securing`).
//!
//! The origin URI carries what the delivery knew:
//! `nats-jetstream://server/orders/orders.new?seq=42`. A send target is
//! `nats-jetstream://host:4222/orders.new`, `host:4222/orders.new`, or a
//! subject alone on the configured server.
//!
//! **Built with its `declaration` feature alone** the crate is
//! [`declaration`], the nats technology's `name` among it.

#[cfg(feature = "default")]
pub mod api;
#[cfg(feature = "default")]
pub mod client;
#[cfg(feature = "declaration")]
pub mod declaration;
#[cfg(feature = "default")]
pub mod session;

#[cfg(feature = "default")]
use std::net::TcpListener;
#[cfg(feature = "default")]
use std::time::Duration;

#[cfg(feature = "default")]
pub use client::{JetStream, Pulled};
#[cfg(feature = "default")]
use declaration::{DEFAULT_BATCH, DEFAULT_CONSUMER};
#[cfg(feature = "default")]
use nats::securing::Secured;
#[cfg(feature = "default")]
use net::Target;
#[cfg(feature = "default")]
pub use session::{Event, Session};
#[cfg(feature = "default")]
use transport::error::{Result, TransportError, protocol_error};
#[cfg(feature = "default")]
use transport::listening::{Accepting, Listening};
#[cfg(feature = "default")]
use transport::loopback::{FarEnd, LOOPBACK_TIMEOUT, Loopback};
#[cfg(feature = "default")]
use transport::{
    Acknowledgement, ArrivalIdentity, Arrived, Configured, Directions, Pool, Taken, Transport,
    Verdict, destination, socket,
};
#[cfg(feature = "default")]
use xcore::settings::{Read, Settings};

#[cfg(feature = "default")]
#[derive(Clone, Debug)]
pub struct JetStreamTransport {
    server: String,
    stream: String,
    subject: String,
    consumer: String,
    name: String,
    batch: usize,
    timeout: Option<Duration>,
    /// The TLS and the login each connection is secured by.
    secured: Secured,
    /// The connections a send publishes on, connected once per server and
    /// kept.
    publishers: Pool<JetStream>,
    /// The connection a receive pulls on, its stream and consumer made sure
    /// of on the first receive and kept.
    consumers: Pool<JetStream>,
}

#[cfg(feature = "default")]
impl JetStreamTransport {
    /// Speak to the server at `server` about `stream`, which covers
    /// `subject`. The consumer is `xmip` until named.
    #[must_use]
    pub fn new(
        server: impl Into<String>,
        stream: impl Into<String>,
        subject: impl Into<String>,
    ) -> Self {
        Self {
            server: server.into(),
            stream: stream.into(),
            subject: subject.into(),
            consumer: DEFAULT_CONSUMER.to_string(),
            name: nats::declaration::DEFAULT_NAME.to_string(),
            batch: DEFAULT_BATCH,
            timeout: None,
            secured: Secured::default(),
            publishers: Pool::new(),
            consumers: Pool::new(),
        }
    }

    /// The durable consumer this Location pulls as. Two Locations with one
    /// name share one place in the stream.
    #[must_use]
    pub fn pulling_as(mut self, consumer: impl Into<String>) -> Self {
        self.consumer = consumer.into();
        self
    }

    /// The name this Location presents in CONNECT.
    #[must_use]
    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// How many messages one receive pulls at most.
    #[must_use]
    const fn in_batches_of(mut self, batch: usize) -> Self {
        self.batch = batch;
        self
    }

    /// Connect to the server as a client.
    ///
    /// # Errors
    /// Where the server could not be reached or does not run `JetStream`.
    pub fn connect(&self) -> Result<JetStream> {
        let securing = self.secured.now(&self.server, "nats-jetstream")?;
        JetStream::secured(&self.server, &self.name, self.timeout, &securing, false)
    }

    /// Bind as the far end clients connect to, and report the address.
    ///
    /// # Errors
    /// Where the address is taken, malformed, or not permitted.
    pub fn bind(&self) -> Result<(TcpListener, String)> {
        socket::bind_tcp(&self.server)
    }

    /// Accept one client on an already-bound listener, serving this
    /// transport's stream.
    ///
    /// # Errors
    /// Where the connection could not be accepted or the handshake failed.
    pub fn accept_one(&self, listener: &TcpListener) -> Result<Session> {
        Ok(Session::accept(listener, self.timeout)?.with_stream(&self.stream, &[&self.subject]))
    }

    /// Where a target names the server and subject itself, or is a subject
    /// alone on this transport's server, or empty and this transport's
    /// subject (`transport::destination::on_server`).
    fn resolve<'a>(&'a self, target: &'a str) -> (&'a str, &'a str) {
        let named = Target::naming_server(Self::SCHEMES, target);
        destination::on_server(target, named, (&self.server, &self.subject))
    }
}

#[cfg(feature = "default")]
impl Transport for JetStreamTransport {
    fn name(&self) -> &'static str {
        "nats-jetstream"
    }

    fn directions(&self) -> Directions {
        Directions::BOTH
    }

    fn arrivals(&self) -> transport::Arrivals {
        transport::Arrivals::Ordered(
            "the acknowledgement goes on the session the receive reads from",
        )
    }

    fn waiting(&self) -> transport::Waiting {
        transport::Waiting::Waits(
            "what has come is handed on at once; \
             where nothing has, a pull waits for the first",
        )
    }

    /// What a pull has delivered, at most a batch, or the first that comes
    /// where nothing has: on the connection the first receive opened and made
    /// sure of the stream and consumer on, and kept. Nothing is
    /// acknowledged here: each message's [`answering`] `+ACK`s it after the
    /// receive cycle accepted it, `+TERM`s it when it refused it and
    /// `-NAK`s it when the cycle failed.
    fn receive_up_to(&self, most: usize) -> Result<Vec<Arrived>> {
        let batch = self.batch.min(most);
        let pulled = self.consumers.delivered(
            self.server.as_str(),
            || {
                let mut client = self.connect()?;
                client.ensure_stream(&self.stream, &[&self.subject])?;
                client.ensure_consumer(&self.stream, &self.consumer)?;
                Ok(client)
            },
            batch,
            |client| client.next_pulled(&self.stream, &self.consumer, batch),
        )?;
        Ok(pulled
            .into_iter()
            .map(|message| {
                let sequence = match api::stream_seq_of(&message.ack_subject) {
                    Some(number) => number.to_string(),
                    None => String::new(),
                };
                let acknowledgement = answering(&self.consumers, &self.server, message.ack_subject);
                Arrived::whole(message.origin_uri, message.payload, acknowledgement)
                    .with_record(&["jetstream", &self.server, &self.stream, &sequence])
                    .detected()
            })
            .collect())
    }

    fn stop_waiting(&self) {
        self.consumers.stop_waiting();
    }

    fn sending(&self) -> transport::Sending {
        transport::Sending::Gathered(
            "one PUB carries the whole body within the server's max_payload",
        )
    }

    fn taking(&self) -> transport::Taking {
        transport::Taking::Whole("one MSG carries the whole body")
    }

    /// Publish on the connection kept for the server, connected on the
    /// first send to it, and wait for the stream's acknowledgement.
    /// The key is the message's `Nats-Msg-Id` header: a stream that holds a
    /// message under that id within its duplicate window stores nothing,
    /// and acknowledges the first one's sequence.
    fn send_from(&self, target: &str, outgoing: transport::Outgoing<'_>) -> Result<()> {
        let bytes: &[u8] = &outgoing.gather()?;
        self.publish(target, bytes, outgoing.key())
    }
}

#[cfg(feature = "default")]
impl JetStreamTransport {
    /// The one send, on the publisher kept for the target's server.
    fn publish(&self, target: &str, bytes: &[u8], key: Option<&str>) -> Result<()> {
        let (server, subject) = self.resolve(target);
        self.publishers.exchange(
            server,
            || {
                let securing = self.secured.now(server, "nats-jetstream")?;
                JetStream::secured(server, &self.name, self.timeout, &securing, true)
            },
            |client| client.publish(subject, bytes, key).map(|_| ()),
        )
    }
}

/// The acknowledgement of a pulled message, published to `ack_subject` on
/// the connection `consumers` keeps for `server`: `+ACK` on
/// [`Verdict::Accepted`], `+TERM` on [`Verdict::Refused`] — the server
/// stops delivering it without counting it processed — and `-NAK` on
/// [`Verdict::Failed`] for the server to deliver it again at once, each
/// flushed — one PING and PONG. Where the
/// server closed that connection meanwhile none is opened: the server
/// delivers again, after the consumer's ack wait, what was not answered.
#[cfg(feature = "default")]
fn answering(consumers: &Pool<JetStream>, server: &str, ack_subject: String) -> Acknowledgement {
    let consumers = consumers.clone();
    let server = server.to_string();
    Acknowledgement::deferred(move |verdict| {
        consumers.kept(
            server.as_str(),
            "the connection that pulled the message is closed; \
             the server delivers it again after the ack wait",
            |client| match verdict {
                Verdict::Accepted => client.ack(&ack_subject),
                Verdict::Refused(_) => client.term(&ack_subject),
                Verdict::Failed => client.nak(&ack_subject),
            },
        )
    })
}

#[cfg(feature = "default")]
impl Configured for JetStreamTransport {
    const SETTINGS: &'static Settings = declaration::SETTINGS;
    const SCHEMES: &'static [&'static str] = declaration::SCHEMES;

    /// The subject setting: the address names only the server.
    fn own_target(_address: &str) -> &str {
        destination::OWN
    }

    fn timeout_kept(&mut self) -> Option<&mut dyn transport::configured::TimeoutKept> {
        Some(&mut self.timeout)
    }

    fn configured(address: &str, settings: &Read) -> Result<Self> {
        let stream = settings.optional_text("stream").unwrap_or_default();
        let mut transport =
            Self::new(address, stream, settings.text("subject")).named(settings.text("name"));
        if let Some(consumer) = settings.optional_text("consumer") {
            transport = transport.pulling_as(consumer);
        }
        if let Some(batch) = settings.optional_integer("batch") {
            let batch = usize::try_from(batch).ok().ok_or_else(|| {
                TransportError::permanent(format!(
                    "a batch of {batch} is more than this system holds"
                ))
            })?;
            transport = transport.in_batches_of(batch);
        }
        transport.secured = Secured::configured(settings);
        Ok(transport)
    }

    /// CONNECT presents a user and its password.
    const FRAMES: &'static [transport::Frame] = &[transport::Frame::Login];

    /// The password the identity presents, beside the user it or `username`
    /// names.
    fn presenting(mut self, presenting: transport::Presenting) -> Result<Self> {
        self.secured = self.secured.presenting(presenting)?;
        Ok(self)
    }
}

#[cfg(feature = "default")]
impl JetStreamTransport {
    /// Both ends on this machine: an ephemeral local port, the loopback
    /// timeout, one stream called `probe` over one subject called `probe`.
    #[must_use]
    pub fn loopback() -> Self {
        Self::new("127.0.0.1:0", "probe", "probe").timing_out_after(LOOPBACK_TIMEOUT)
    }
}

#[cfg(feature = "default")]
impl Accepting for JetStreamTransport {
    fn take_one(self, listener: &TcpListener) -> Result<Taken> {
        let mut session = self.accept_one(listener)?;
        // The acknowledgement goes out before the publish is reported, so
        // the client has its sequence by the time this returns.
        session
            .next_publish()?
            .ok_or_else(|| protocol_error("the client closed without publishing"))
    }
}

#[cfg(feature = "default")]
impl Loopback for JetStreamTransport {
    fn arrival_identity(&self) -> ArrivalIdentity {
        ArrivalIdentity::Unnamed(
            "the broker delivers it and names no sender; the peer is the broker",
        )
    }

    fn far_end(&self) -> Result<Box<dyn FarEnd>> {
        Ok(Box::new(Listening::new(self.clone(), self.bind()?)))
    }

    /// A fresh client to `address`, publishing on this transport's subject
    /// and waiting for the stream's acknowledgement by sequence.
    fn send_to(&self, address: &str, payload: &[u8]) -> Result<()> {
        Self {
            server: address.to_string(),
            ..self.clone()
        }
        .send(&self.subject, payload)
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;
    use transport::payload::{edge_payloads, sized_payloads};
    use xcore::settings::Applies;

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    fn far_end() -> JetStreamTransport {
        JetStreamTransport::new("127.0.0.1:0", "orders", "orders.*").timing_out_after(secs(2))
    }

    #[test]
    fn nats_jetstream_declares_its_settings_and_reads_through_them() {
        use xcore::settings::{Given, given};
        JetStreamTransport::SETTINGS.assert_sound();
        let given = [
            given("stream", "orders"),
            given("subject", "orders.*"),
            ("batch".to_string(), Given::Integer(25)),
            given("timeout", "2s"),
        ];
        let built = JetStreamTransport::open("bus:4222", Applies::Receive, &given).expect("built");
        assert_eq!(built.stream, "orders");
        assert_eq!(built.subject, "orders.*");
        assert_eq!(built.consumer, DEFAULT_CONSUMER);
        assert_eq!(built.batch, 25);
        assert_eq!(built.timeout, Some(secs(2)));
        let sent = JetStreamTransport::open("bus:4222", Applies::Send, &given[1..2]);
        assert_eq!(sent.expect("built").batch, DEFAULT_BATCH);
        let Err(refused) = JetStreamTransport::open("bus:4222", Applies::Send, &given) else {
            panic!("stream is a receive setting");
        };
        assert!(
            refused.message.contains("\"stream\""),
            "{}",
            refused.message
        );
    }

    #[test]
    fn a_publish_is_stored_and_acknowledged_by_sequence() {
        let far_end = far_end();
        let (listener, address) = far_end.bind().expect("binding");
        let sender = std::thread::spawn(move || {
            let near = JetStreamTransport::new(address.clone(), "orders", "orders.new")
                .timing_out_after(secs(2));
            near.send("orders.new", b"order 1\r\nline 2")?;
            near.send(&format!("nats-jetstream://{address}/orders.cancel"), b"")?;
            let mut client = near.connect()?;
            let seq = client.publish("orders.new", b"third", None)?;
            drop(client);
            let mut impatient = JetStream::connect(&address, "probe", Some(secs(1)))?;
            let refused = impatient.publish("other.subject", b"nobody", None);
            Ok::<_, TransportError>((seq, refused))
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        let first = session.next_publish().expect("first").expect("one");
        assert_eq!(first.bytes, b"order 1\r\nline 2");
        assert!(first.origin_uri.ends_with("/orders/orders.new?seq=1"));
        // The same server, so the same connection: connected once.
        let second = session.next_publish().expect("second").expect("one");
        assert!(second.origin_uri.ends_with("/orders/orders.cancel?seq=2"));
        assert_eq!(second.bytes, [] as [u8; 0]);
        let mut session = far_end.accept_one(&listener).expect("third");
        assert_eq!(
            session.next_publish().expect("third").expect("one").bytes,
            b"third"
        );
        assert_matches!(session.next_publish(), Ok(None), "closed");
        let mut session = far_end.accept_one(&listener).expect("fourth");
        assert_matches!(session.next_publish(), Ok(None), "gave up");
        assert_eq!(session.stored(), 0, "other.subject is not under orders.*");
        let (seq, refused) = sender.join().expect("thread").expect("sending");
        assert_eq!(seq, 1);
        let error = refused.expect_err("no stream took it");
        assert!(error.retryable);
        assert!(error.message.contains("no stream acknowledged"));
    }

    #[test]
    fn a_send_location_publishes_to_its_subject_and_a_target_naming_another_wins() {
        use xcore::settings::given;
        let far_end = far_end();
        let (listener, address) = far_end.bind().expect("binding");
        let location = format!("nats-jetstream://{address}");
        let sender = std::thread::spawn(move || {
            let given = [given("subject", "orders.new"), given("timeout", "2s")];
            let near = JetStreamTransport::open(&location, Applies::Send, &given)?;
            near.send(JetStreamTransport::own_target(&location), b"own")?;
            near.send("orders.cancel", b"other")
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        let own = session.next_publish().expect("own").expect("one");
        assert!(
            own.origin_uri.contains("/orders.new?"),
            "{}",
            own.origin_uri
        );
        let other = session.next_publish().expect("other").expect("one");
        assert!(
            other.origin_uri.contains("/orders.cancel?"),
            "{}",
            other.origin_uri
        );
        sender.join().expect("thread").expect("sending");
    }

    #[test]
    fn what_only_a_server_sends_is_answered_err_over_what_the_client_sent_after() {
        // A client pipelines. The -ERR is written with megabytes it sent
        // after the INFO unread, which a bare drop resets away on Windows.
        let far_end = far_end();
        let (listener, address) = far_end.bind().expect("binding");
        let serving = std::thread::spawn(move || {
            let mut session = far_end.accept_one(&listener).expect("accepting");
            session.next_event().expect_err("refused")
        });
        let head = b"CONNECT {}\r\nINFO {}\r\nPUB orders.new 4194304\r\n";
        let answer = transport::unread::answered_over_unread(&address, head, b'x', |stream| {
            let mut reader = std::io::BufReader::new(stream);
            let mut said = String::new();
            for _ in 0..2 {
                if let Err(error) = std::io::BufRead::read_line(&mut reader, &mut said) {
                    said.push_str(&error.to_string());
                }
            }
            said
        });
        assert!(
            answer.contains("\r\n-ERR 'Unknown Protocol Operation'"),
            "{answer}"
        );
        let refused = serving.join().expect("the far end");
        assert!(refused.message.contains("Info"), "{refused}");
    }

    #[test]
    fn a_thousand_publishes_connect_once_and_a_connection_the_server_closed_is_replaced() {
        const SENDS: usize = 1000;
        let far_end = far_end().timing_out_after(secs(5));
        let (listener, address) = far_end.bind().expect("binding");
        let near =
            JetStreamTransport::new(address, "orders", "orders.new").timing_out_after(secs(5));
        let sending = near.clone();
        let sender = std::thread::spawn(move || {
            for n in 0..SENDS {
                sending.send("orders.new", n.to_string().as_bytes())?;
            }
            sending.send("orders.new", b"after the close")
        });
        // One CONNECT for every publish: one session accepted.
        let mut session = far_end.accept_one(&listener).expect("accepting");
        for n in 0..SENDS {
            let arrived = session.next_publish().expect("publish").expect("one");
            assert_eq!(arrived.bytes, n.to_string().as_bytes());
        }
        drop(session);
        let mut again = far_end.accept_one(&listener).expect("a new connection");
        let last = again.next_publish().expect("publish").expect("one");
        assert_eq!(last.bytes, b"after the close");
        sender.join().expect("thread").expect("sending");
        assert_eq!(near.publishers.opened(), 2);
    }

    #[test]
    fn a_receive_ensures_the_stream_and_consumer_then_pulls_and_acks_naks_or_terms() {
        let far_end = far_end();
        let (listener, address) = far_end.bind().expect("binding");
        let receiver = std::thread::spawn(move || {
            let near = JetStreamTransport::new(address, "orders", "orders.*")
                .pulling_as("probe")
                .in_batches_of(3)
                .timing_out_after(secs(2));
            let mut came = std::collections::VecDeque::new();
            let mut next = || {
                while came.is_empty() {
                    came.extend(near.receive()?);
                }
                transport::arrived::next_arrival(came.pop_front(), "came")
            };
            let first = next()?;
            assert!(first.defers());
            let first = first.taken()?;
            let second = next()?;
            let origin = second.origin_uri.clone();
            assert!(second.source_record().is_some());
            second.failed()?;
            next()?.refused(transport::Refusal::Forbidden)?;
            Ok::<_, TransportError>((first, origin))
        });
        let mut session = Session::accept(&listener, Some(secs(2)))
            .expect("accepting")
            .with_stream("orders", &["orders.*"])
            .with_messages("orders.new", &[b"first", b"second", b"third"]);
        let mut events = Vec::new();
        while let Some(event) = session.next_event().expect("serving") {
            events.push(event);
        }
        assert_eq!(
            events,
            [
                Event::ConsumerCreated("probe".into()),
                Event::Fetched {
                    consumer: "probe".into(),
                    delivered: 3
                },
                Event::Acked(1),
                Event::Naked(2),
                Event::Termed(3),
            ]
        );
        assert_eq!(session.acked(), [1]);
        let (first, second) = receiver.join().expect("thread").expect("receiving");
        assert_eq!(first.bytes, b"first");
        assert!(first.origin_uri.ends_with("/orders/orders.new?seq=1"));
        assert!(second.ends_with("/orders/orders.new?seq=2"));

        // A bare session has no stream: the receive creates it and the
        // consumer, finds nothing, and nothing there is not an error.
        let address = listener.local_addr().expect("address").to_string();
        let receiver = std::thread::spawn(move || {
            JetStreamTransport::new(address, "orders", "orders.*")
                .timing_out_after(secs(1))
                .receive()
        });
        let mut session = Session::accept(&listener, Some(secs(2))).expect("accepting");
        let mut events = Vec::new();
        while let Some(event) = session.next_event().expect("serving") {
            events.push(event);
        }
        assert_eq!(events[0], Event::StreamCreated("orders".into()));
        assert_eq!(events[1], Event::ConsumerCreated("xmip".into()));
        assert!(receiver.join().expect("thread").expect("empty").is_empty());
    }

    #[test]
    fn a_pull_that_did_not_fill_hands_on_what_came_and_stands_for_the_next_receive() {
        let (listener, address) = far_end().bind().expect("binding");
        // No timeout: a receive that waits waits for good.
        let near = JetStreamTransport::new(address, "orders", "orders.*").in_batches_of(3);
        let receiver = std::thread::spawn(move || {
            let mut arrived = near.receive()?;
            assert_eq!(arrived.len(), 1);
            arrived.remove(0).taken()?;
            near.stop_waiting();
            near.receive().map(|arrived| arrived.len())
        });
        let mut session = Session::accept(&listener, Some(secs(5)))
            .expect("accepting")
            .with_stream("orders", &["orders.*"])
            .with_messages("orders.new", &[b"lone"]);
        let mut pulls = 0;
        while let Some(event) = session.next_event().expect("serving") {
            pulls += usize::from(matches!(event, Event::Fetched { .. }));
        }
        assert_eq!(receiver.join().expect("thread").expect("ended"), 0);
        assert_eq!(pulls, 1);
    }

    #[test]
    fn three_receives_make_sure_once_and_a_connection_the_server_closed_is_replaced() {
        let (listener, address) = far_end().bind().expect("binding");
        let near = JetStreamTransport::new(address, "orders", "orders.*")
            .in_batches_of(1)
            .timing_out_after(secs(2));
        let (go, going) = std::sync::mpsc::channel();
        let receiver = std::thread::spawn(move || {
            let mut arrived = Vec::new();
            for _ in 0..3 {
                for one in near.receive()? {
                    arrived.push(one.taken()?.bytes);
                }
            }
            going.recv().expect("go");
            for one in near.receive()? {
                arrived.push(one.taken()?.bytes);
            }
            Ok::<_, TransportError>((arrived, near.consumers.opened()))
        });
        // A second's quiet ends the serving of the first session: the
        // client waits for the word to go on, its connection still open.
        let accept = || {
            Session::accept(&listener, Some(secs(1)))
                .expect("accepting")
                .with_stream("orders", &["orders.*"])
                .with_messages("orders.new", &[b"first", b"second", b"third"])
        };
        let served = |session: &mut Session| {
            let mut events = Vec::new();
            while let Ok(Some(event)) = session.next_event() {
                events.push(event);
            }
            events
        };
        let count =
            |events: &[Event], what: fn(&Event) -> bool| events.iter().filter(|e| what(e)).count();
        let acked = |e: &Event| matches!(e, Event::Acked(_));
        let made = |e: &Event| matches!(e, Event::ConsumerCreated(_));
        // One connection and one consumer made sure of, for three pulls.
        let mut session = accept();
        let events = served(&mut session);
        assert_eq!(count(&events, acked), 3, "{events:?}");
        assert_eq!(count(&events, made), 1, "{events:?}");
        drop(session);
        go.send(()).expect("went");
        let mut again = accept();
        let events = served(&mut again);
        assert_eq!(count(&events, acked), 1, "{events:?}");
        let (arrived, opened) = receiver.join().expect("thread").expect("receiving");
        let bytes: Vec<&[u8]> = arrived.iter().map(Vec::as_slice).collect();
        assert_eq!(bytes, [&b"first"[..], b"second", b"third", b"first"]);
        assert_eq!(opened, 2);
    }

    #[test]
    fn a_server_without_jetstream_or_speaking_nonsense_is_refused() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address").to_string();
        std::thread::spawn(move || {
            for info in [
                &b"INFO {\"server_id\":\"core\",\"version\":\"2.10.0\"}\r\n"[..],
                &b"INFO {\"jetstream\":true}\r\nCONNECT {}\r\n"[..],
                &b"220 mail.example ESMTP\r\n"[..],
            ] {
                let (mut stream, _) = listener.accept().expect("accept");
                std::io::Write::write_all(&mut stream, info).expect("write");
                // Take everything the client says up to its PING, so closing
                // is a FIN rather than a reset over unread bytes.
                let mut heard = Vec::new();
                let mut sink = [0u8; 1024];
                while !heard.ends_with(b"PING\r\n") {
                    match std::io::Read::read(&mut stream, &mut sink) {
                        Ok(0) | Err(_) => break,
                        Ok(n) => heard.extend_from_slice(&sink[..n]),
                    }
                }
            }
        });
        let near = JetStreamTransport::new(address, "orders", "orders.*").timing_out_after(secs(2));
        let error = near.connect().expect_err("no jetstream");
        assert!(!error.retryable);
        assert!(error.message.contains("does not run JetStream"));
        let mut client = near.connect().expect("connected");
        let error = client.flush().expect_err("a CONNECT from a server");
        assert!(!error.retryable);
        assert!(!near.connect().expect_err("not nats").retryable);
        assert!(near.claims().is_none());
        assert_eq!(near.name(), "nats-jetstream");
    }

    #[test]
    fn the_loopback_round_returns_the_payload_and_its_origin() {
        let loopback = JetStreamTransport::loopback();
        let arrived = loopback.round(b"pub\r\nlished").expect("round");
        assert_eq!(arrived.bytes, b"pub\r\nlished");
        assert!(
            arrived
                .origin_uri
                .starts_with("nats-jetstream://127.0.0.1:")
        );
        assert!(arrived.origin_uri.ends_with("/probe/probe?seq=1"));
        assert_matches!(loopback.ceiling(), None);
        assert_matches!(loopback.refuses(b"anything"), None);
    }

    #[test]
    fn the_loopback_returns_the_edge_payloads_whole() {
        let loopback = JetStreamTransport::loopback();
        for (name, payload) in [edge_payloads(), sized_payloads()].concat() {
            let arrived = loopback.round(&payload).expect(name);
            assert!(arrived.bytes == payload, "{name} came back changed");
        }
    }

    #[test]
    fn a_location_logs_in_and_connects_in_tls_where_it_asks() {
        use transport::secured::Kept;
        use xcore::settings::{Given, given};
        let far_end = far_end();
        let (listener, address) = far_end.bind().expect("binding");
        let (guarded, trust) = transport::connected::behind_tls(&address, 1).expect("in TLS");
        let kept = std::sync::Arc::new(Kept::default());
        let settings = [
            given("subject", "orders.new"),
            given("username", "orders"),
            ("tls".to_string(), Given::Boolean(true)),
            given("timeout", "2s"),
        ];
        let mut near = JetStreamTransport::open(&guarded, Applies::Send, &settings)
            .expect("built")
            .presenting(kept.presenting("example.jetstream"))
            .expect("a user is named");
        assert!(near.secured.securing.guard.is_some(), "tls is read");
        near.secured.securing.guard = Some(trust);
        let unset = near.send("orders.new", b"none").expect_err("not set");
        assert!(
            unset.message.contains("'example.jetstream' is not set"),
            "{unset}"
        );
        let password = xcore::SecretKind::Password;
        kept.set("example.jetstream", password, &Kept::drawn());
        let sender = std::thread::spawn(move || near.send("orders.new", b"sealed"));
        let mut session = far_end.accept_one(&listener).expect("accepting");
        let sent = session.next_publish().expect("published").expect("one");
        assert_eq!(sent.bytes, b"sealed");
        sender.join().expect("thread").expect("sent");
    }
}
