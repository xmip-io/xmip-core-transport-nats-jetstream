//! The client's side of one connection to a server that runs `JetStream`:
//! the API requests a Location needs, a publish that waits for its
//! acknowledgement, a pull that takes a batch, and the acknowledgement —
//! `+ACK` or `-NAK` — of each message taken.
//!
//! The connection is the nats technology's [`nats::Client`]: its connect,
//! INFO and CONNECT, its lines, its pings answered. What is here is the
//! request and reply `JetStream` speaks over it — a reply subject on the
//! PUB, and the MSG that answers on it.

use std::borrow::Cow;
use std::time::Duration;

use codec::{hex, random};
use nats::Client;
use nats::securing::Securing;
use nats::wire::Line;
use serde_json::Value;
use transport::error::{Result, TransportError, protocol_error};
use transport::pool::Pooled;
use transport::subscription::Subscribed;
use xcore::clock::nanos;
use xcore::{Clock, SystemClock};

use crate::api::{self, Answer};

#[derive(Debug)]
pub struct JetStream {
    client: Client,
    inbox: String,
    requests: u64,
    /// The pull that stands, and what the server still owes it.
    pull: Option<Pull>,
    /// The message looked ahead to, and how looking ended where it failed.
    ahead: Option<Result<Option<Pulled>>>,
}

/// A pull the server answers with messages as they come.
#[derive(Debug)]
struct Pull {
    stream: String,
    /// The subject the server says it ran out on.
    reply: String,
    /// How many messages of it have not come.
    left: usize,
    /// When the server lets it go, on the monotonic clock; `None` where it
    /// stands until they came.
    until: Option<i128>,
}

impl Pull {
    /// Whether nothing more comes of it.
    fn over(&self) -> bool {
        self.left == 0 || self.until.is_some_and(|until| now() >= until)
    }
}

fn now() -> i128 {
    SystemClock.monotonic_nanos()
}

/// One message a pull took: where it came from, its body, and the subject
/// its `+ACK` or `-NAK` is published to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pulled {
    pub origin_uri: String,
    pub payload: Vec<u8>,
    pub ack_subject: String,
}

impl JetStream {
    /// Connect to `server` as a NATS client presenting `name`, and listen on
    /// an inbox of this connection's own.
    ///
    /// # Errors
    /// Where the server could not be reached, did not open with INFO, or
    /// does not run `JetStream`.
    pub fn connect(server: &str, name: &str, timeout: Option<Duration>) -> Result<Self> {
        Self::open(Client::connect(server, name, timeout)?)
    }

    /// [`JetStream::connect`] for a publisher: a connection that says it
    /// sends headers, so a keyed publish can carry its `Nats-Msg-Id`. A
    /// consumer connects without, and is delivered messages without them.
    ///
    /// # Errors
    /// As [`JetStream::connect`].
    pub fn publishing(server: &str, name: &str, timeout: Option<Duration>) -> Result<Self> {
        Self::open(Client::connect_with_headers(server, name, timeout)?)
    }

    /// Connect to `server` secured as `securing` says, a publisher's
    /// connection where it says it sends `headers`.
    ///
    /// # Errors
    /// As [`JetStream::connect`], where TLS could not be agreed, and where
    /// the server refused the login.
    pub fn secured(
        server: &str,
        name: &str,
        timeout: Option<Duration>,
        securing: &Securing,
        headers: bool,
    ) -> Result<Self> {
        Self::open(Client::secured(server, name, timeout, securing, headers)?)
    }

    fn open(client: Client) -> Result<Self> {
        let info: Value = serde_json::from_str(client.info())
            .map_err(|e| protocol_error(format!("an INFO that is not JSON: {e}")))?;
        if info.get("jetstream").and_then(Value::as_bool) != Some(true) {
            return Err(protocol_error("the server does not run JetStream"));
        }
        let mut jetstream = Self {
            client,
            inbox: format!("{}.{}", api::INBOX, hex::encode(&random::array::<16>())),
            requests: 0,
            pull: None,
            ahead: None,
        };
        let inbox = format!("{}.*", jetstream.inbox);
        jetstream.client.write(&Line::Sub {
            subject: Cow::Owned(inbox),
            queue: None,
            sid: Cow::Borrowed("1"),
        })?;
        Ok(jetstream)
    }

    /// The stream, created over `subjects` where it is not there.
    ///
    /// # Errors
    /// Where the server went away or refused the stream.
    pub fn ensure_stream(&mut self, stream: &str, subjects: &[&str]) -> Result<()> {
        match self.request(&api::stream_info(stream), &Value::Null)? {
            Answer::Ok(_) => Ok(()),
            Answer::Error(error) if error.is_not_found() => {
                let config = api::stream_config(stream, subjects);
                self.request(&api::stream_create(stream), &config)?
                    .into_value()
                    .map(|_| ())
            }
            Answer::Error(error) => Err(error.into()),
        }
    }

    /// The durable pull consumer, created where it is not there.
    ///
    /// # Errors
    /// Where the server went away or refused the consumer.
    pub fn ensure_consumer(&mut self, stream: &str, consumer: &str) -> Result<()> {
        match self.request(&api::consumer_info(stream, consumer), &Value::Null)? {
            Answer::Ok(_) => Ok(()),
            Answer::Error(error) if error.is_not_found() => {
                let config = api::consumer_config(stream, consumer);
                self.request(&api::consumer_create(stream, consumer), &config)?
                    .into_value()
                    .map(|_| ())
            }
            Answer::Error(error) => Err(error.into()),
        }
    }

    /// Publish `bytes` on `subject`, under `key` as its `Nats-Msg-Id`
    /// where there is one, and wait for the stream that took it to say so;
    /// the sequence it was stored at. A stream that holds a message under
    /// that id within its duplicate window stores nothing and answers the
    /// first one's sequence.
    ///
    /// # Errors
    /// Where no stream answered before the timeout — no stream covers the
    /// subject, or the server is slow, and both are worth another try — or
    /// the server refused the message.
    pub fn publish(&mut self, subject: &str, bytes: &[u8], key: Option<&str>) -> Result<u64> {
        let reply = self.next_reply();
        let payload = Cow::Borrowed(bytes);
        self.client.write(&match key {
            Some(key) => Line::HPub {
                subject: Cow::Borrowed(subject),
                reply: Some(Cow::Borrowed(&reply)),
                headers: vec![(Cow::Borrowed(api::MSG_ID), Cow::Borrowed(key))],
                payload,
            },
            None => Line::Pub {
                subject: Cow::Borrowed(subject),
                reply: Some(Cow::Borrowed(&reply)),
                payload,
            },
        })?;
        let answer = self.wait_for(&reply).map_err(|error| {
            if error.retryable {
                TransportError::retryable(format!(
                    "no stream acknowledged {subject}: {}",
                    error.message
                ))
            } else {
                error
            }
        })?;
        let ack = Answer::parse(&answer)?.into_value()?;
        ack.get("seq")
            .and_then(Value::as_u64)
            .ok_or_else(|| protocol_error("a publish acknowledged without a sequence"))
    }

    /// The next message of `consumer` on `stream`, not acknowledged, or
    /// `None` when the server closed or its pull ran out. Where no pull
    /// stands, one for up to `batch` messages is asked for first; it stands
    /// until they came, over as many receives as it takes, or until the
    /// server lets it go as this connection's read timeout nears.
    ///
    /// # Errors
    /// Where the connection broke, nothing arrived before the timeout, or
    /// the server reported an error.
    pub fn next_pulled(
        &mut self,
        stream: &str,
        consumer: &str,
        batch: usize,
    ) -> Result<Option<Pulled>> {
        if let Some(ahead) = self.ahead.take() {
            return ahead;
        }
        if self.pull.as_ref().is_none_or(Pull::over) {
            self.ask(stream, consumer, batch)?;
        }
        while self.pull.is_some() {
            match self.client.next_line()? {
                Some(line) => {
                    if let Some(pulled) = self.pulled(line) {
                        return Ok(Some(pulled));
                    }
                }
                None => break,
            }
        }
        Ok(None)
    }

    /// Ask for up to `batch` messages.
    fn ask(&mut self, stream: &str, consumer: &str, batch: usize) -> Result<()> {
        let reply = self.next_reply();
        let expires = self.client.read_timeout().map(|t| t.mul_f32(0.9));
        let request = api::next_request(batch, expires);
        self.pull = Some(Pull {
            stream: stream.to_string(),
            reply: reply.clone(),
            left: batch,
            until: expires.map(|expires| now().saturating_add(nanos(expires))),
        });
        self.client.write(&Line::Pub {
            subject: Cow::Owned(api::msg_next(stream, consumer)),
            reply: Some(Cow::Owned(reply)),
            payload: Cow::Owned(request.to_string().into_bytes()),
        })
    }

    /// The message `line` delivered, counted off its pull. The server's word
    /// that a pull ran out lets it go.
    fn pulled(&mut self, line: Line<'static>) -> Option<Pulled> {
        let Line::Msg {
            subject,
            reply,
            payload,
            ..
        } = line
        else {
            return None;
        };
        let pull = self.pull.as_mut()?;
        let Some(ack) = reply.filter(|ack| ack.starts_with(api::ACK_PREFIX)) else {
            self.pull
                .take_if(|pull| *subject == pull.reply && pull.over());
            return None;
        };
        let seq = api::stream_seq_of(&ack).unwrap_or(0);
        let origin_uri = format!(
            "nats-jetstream://{}/{}/{subject}?seq={seq}",
            self.client.server(),
            pull.stream
        );
        pull.left = pull.left.saturating_sub(1);
        Some(Pulled {
            origin_uri,
            payload: payload.into_owned(),
            ack_subject: ack.into_owned(),
        })
    }

    /// `+ACK` a message [`JetStream::next_pulled`] took, to its acknowledgement
    /// subject, so the server does not deliver it again; flushed, so the
    /// server has read it.
    ///
    /// # Errors
    /// Where the server went away.
    pub fn ack(&mut self, ack_subject: &str) -> Result<()> {
        self.answer(ack_subject, api::ACK)
    }

    /// `-NAK` a message [`JetStream::next_pulled`] took, so the server delivers
    /// it again now rather than after the consumer's ack wait; flushed.
    ///
    /// # Errors
    /// Where the server went away.
    pub fn nak(&mut self, ack_subject: &str) -> Result<()> {
        self.answer(ack_subject, api::NAK)
    }

    /// `+TERM` a message [`JetStream::next_pulled`] took: the server stops
    /// delivering it without counting it processed, and publishes a
    /// `MSG_TERMINATED` advisory where something listens for one; flushed.
    ///
    /// # Errors
    /// Where the server went away.
    pub fn term(&mut self, ack_subject: &str) -> Result<()> {
        self.answer(ack_subject, api::TERM)
    }

    fn answer(&mut self, ack_subject: &str, word: &[u8]) -> Result<()> {
        self.client.write(&Line::Pub {
            subject: Cow::Borrowed(ack_subject),
            reply: None,
            payload: Cow::Borrowed(word),
        })?;
        self.flush()
    }

    /// Wait for the server to catch up: PING, and the PONG that says so.
    ///
    /// # Errors
    /// Where the server went away or answered with an error.
    pub fn flush(&mut self) -> Result<()> {
        self.client.flush()
    }

    /// One API request and its answer.
    fn request(&mut self, subject: &str, body: &Value) -> Result<Answer> {
        let reply = self.next_reply();
        let payload = if body.is_null() {
            Cow::Borrowed(&[][..])
        } else {
            Cow::Owned(body.to_string().into_bytes())
        };
        self.client.write(&Line::Pub {
            subject: Cow::Borrowed(subject),
            reply: Some(Cow::Borrowed(&reply)),
            payload,
        })?;
        Answer::parse(&self.wait_for(&reply)?)
    }

    /// The payload of the MSG that answers on `reply`; anything else on the
    /// way is ignored.
    fn wait_for(&mut self, reply: &str) -> Result<Vec<u8>> {
        loop {
            match self.client.next_line()? {
                Some(Line::Msg {
                    subject, payload, ..
                }) if subject == reply => return Ok(payload.into_owned()),
                Some(_) => {}
                None => return Err(protocol_error("the server closed before answering")),
            }
        }
    }

    fn next_reply(&mut self) -> String {
        self.requests = self.requests.wrapping_add(1);
        format!("{}.{}", self.inbox, self.requests)
    }
}

impl Pooled for JetStream {
    /// While the server has not closed the connection.
    fn usable(&mut self) -> bool {
        self.client.usable()
    }
}

impl Subscribed for JetStream {
    fn more(&mut self) -> bool {
        while self.ahead.is_none() {
            let Some(line) = self.client.come() else {
                return false;
            };
            self.ahead = match line {
                Ok(Some(line)) => self.pulled(line).map(|pulled| Ok(Some(pulled))),
                Ok(None) => Some(Ok(None)),
                Err(error) => Some(Err(error)),
            };
        }
        true
    }

    fn reads(&self) -> Result<net::reads::Reads> {
        self.client.reads()
    }
}
