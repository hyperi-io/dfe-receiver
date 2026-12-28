// Project:   dfe-receiver
// File:      src/server/wec/post.rs
// Purpose:   Answer one request of a Windows host
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One request, from its sign-in to its answer.
//!
//! A batch goes on in a task of its own, so a host that hangs up neither stops
//! it nor frees its place.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use aws_lc_rs::digest::{SHA256, digest};
use axum::Extension;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::response::Response;
use bytes::Bytes;
use http::header::{
    AUTHORIZATION, CONNECTION, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, WWW_AUTHENTICATE,
};
use http::request::Parts;
use http::{HeaderMap, HeaderValue, Method, StatusCode, Uri};
use jiff::Timestamp;
use scalo::backoff::Backoff;
use scalo::grippo::xml::Slots;
use serde::Serialize;
use tokio::sync::oneshot;
use tokio::time::{Instant, sleep_until, timeout_at};
use tokio_rustls::rustls::client::verify_server_name;
use tokio_rustls::rustls::pki_types::{ServerName, UnixTime};
use tokio_rustls::rustls::server::ParsedCertificate;
use tokio_rustls::rustls::sign::CertifiedKey;
use tokio_stream::StreamExt;
use tracing::{error, info, warn};

use super::envelope::{self, Bookmark, Charset, Decoded, Event, Events, Message, System};
use super::identity::{HostMatch, Reason, Refusal, Rows, SignIn, SignedIn};
use super::kerberos::{self, Check};
use super::reply::{self, DeliverySignIn, Fault, Later, MAX_ENVELOPE, MAX_RUN};
use super::subscription::NAME_TAKEN;
use super::{
    Batch, Claim, Link, Loaded, Note, Port, Room, Seen, Sender, Shared, Subscriptions, TRANSPORT,
};
use crate::error::{Error, brief};
use crate::pipeline::reserve::Growth;
use crate::pipeline::{Offered, Reservation};
use crate::server::budget::ROW;
use crate::tenancy::{Ingest, Principal};

/// Memory for each byte of a body: the body, its text and its records.
const MEMORY_PER_BYTE: usize = 3;
/// The most events in a batch. Windows' shortest takes 125 bytes, so no batch of its
/// own has more.
const MOST_EVENTS: usize = 4096;
/// What an event takes in memory besides its text.
const EVENT_MEMORY: usize = ROW + 3 * size_of::<Seen>() + 1024;
/// How many events are counted for at a time.
const EVENTS_AT_ONCE: usize = 256;
/// How long the rest of a body nobody will read may take.
const DISCARD: Duration = Duration::from_secs(5);
/// A real host takes an ack at 55 s, and not one at 70.
const LONGEST_HOLD: Duration = Duration::from_secs(55);
/// How long before the host's own limit its answer goes.
const HOLD_MARGIN: Duration = Duration::from_secs(5);

/// The most bytes in a DNS name.
const LONGEST_MACHINE: usize = 255;
const NO_ROOM: Later = Later::new("no_room", "The receiver has no room for this yet.");
const NOT_CONFIRMED: Later = Later::new("not_confirmed", "The events were not confirmed in time.");
const STILL_WAITING: Later = Later::new(
    "still_waiting",
    "An earlier batch of this subscription is still waiting.",
);
const CHANGED: Later = Later::new(
    "config_changed",
    "The receiver's config changed while this batch waited.",
);
const REFUSED: Later = Later::new(
    "event_refused",
    "A destination refused an event, and it could not be set aside.",
);
const NOT_KNOWN: Later = Later::new(
    "old_version",
    "This version of the subscription is not known here.",
);
const TURNED_OFF: Later = Later::new("turned_off", "Windows event collection is turned off here.");
const TOO_MANY: Later = Later::new("connections", "This host has too many connections open.");

/// Where a request is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Target<'a> {
    Root,
    Manager,
    /// The subscription's id, and the [`Offer::run`](super::reply::Offer::run)
    /// its host took.
    Subscription(&'a str, &'a str),
}

impl<'a> Target<'a> {
    fn of(path: &'a str) -> Option<Self> {
        let after = |path: &'a str, prefix: &str| {
            let (start, rest) = path.split_at_checked(prefix.len())?;
            start.eq_ignore_ascii_case(prefix).then_some(rest)
        };
        let rest = after(path, "/wsman")?.trim_end_matches('/');
        if rest.is_empty() {
            return Some(Self::Root);
        }
        if rest.eq_ignore_ascii_case("/SubscriptionManager/WEC") {
            return Some(Self::Manager);
        }
        let id = after(rest, "/subscriptions/")?;
        let (id, run) = id.split_once('/').unwrap_or((id, ""));
        let known = !id.is_empty() && !run.contains('/') && run.len() <= MAX_RUN;
        known.then_some(Self::Subscription(id, run))
    }
}

/// An answer, before its headers.
struct Reply {
    status: StatusCode,
    body: Option<(&'static str, Bytes)>,
    /// Whether the connection ends with it.
    last: bool,
}

impl Reply {
    fn bare(status: StatusCode) -> Self {
        Self {
            status,
            body: None,
            last: false,
        }
    }

    fn soap(status: StatusCode, text: String, charset: Charset) -> Self {
        Self {
            body: Some(reply::encode(text, charset)),
            ..Self::bare(status)
        }
    }

    fn last(self) -> Self {
        Self { last: true, ..self }
    }
}

/// What a body asks for, with nothing borrowed from it.
struct Asked {
    relates_to: Option<String>,
    charset: Charset,
    sender: Sender,
    what: What,
}

enum What {
    Identify,
    Enumerate {
        /// The scheme, name and port the host dialled.
        base: String,
        /// How it signs in when it delivers.
        sign_in: DeliverySignIn,
        /// The most bytes of an answer the host takes.
        room: usize,
        /// The most subscriptions it takes at once, `None` for one that wants
        /// to pull them.
        most: Option<usize>,
    },
    Batch {
        batch: Batch,
        records: Vec<Bytes>,
        /// The total of each notice in it.
        dropped: Vec<Option<u64>>,
        hold: Duration,
    },
    Note {
        /// `None` for a subscription it no longer has.
        name: Option<Arc<str>>,
        version: String,
        note: Note,
    },
    Rejected(Option<String>),
}

/// An event as it goes to the destinations.
#[derive(Serialize)]
struct Record<'a> {
    message: &'a str,
    winlog: Winlog<'a>,
    wec: Provenance<'a>,
}

#[derive(Serialize)]
struct Winlog<'a> {
    computer_name: &'a str,
    channel: &'a str,
    provider_name: &'a str,
    event_id: &'a str,
    record_id: &'a str,
}

#[derive(Serialize)]
struct Provenance<'a> {
    subscription: &'a str,
    host: &'a str,
    sign_in: &'static str,
    host_match: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    parse_error: Option<&'static str>,
}

/// Answer one request on `port`.
pub(super) async fn answer<S: Subscriptions>(
    State(port): State<Arc<Port<S>>>,
    Extension(link): Extension<Arc<Link>>,
    request: Request,
) -> Response {
    let started = Instant::now();
    let metrics = &port.shared.metrics;
    metrics.inc_requests_total(TRANSPORT);
    let (head, body) = request.into_parts();
    let mut authenticate = None;
    let reply = port.reply(&link, &head, body, started, &mut authenticate);
    let reply = reply.await;
    if reply.status.is_success() {
        metrics.inc_requests_success(TRANSPORT);
    } else {
        metrics.inc_requests_error(TRANSPORT);
    }
    metrics.record_request_duration(TRANSPORT, started.elapsed().as_secs_f64());

    let (content_type, body) = reply.body.unzip();
    let mut response = Response::new(body.map_or_else(Body::empty, Body::from));
    *response.status_mut() = reply.status;
    let headers = response.headers_mut();
    if let Some(content_type) = content_type {
        headers.insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    }
    if let Some(ours) = authenticate {
        headers.insert(WWW_AUTHENTICATE, ours);
    }
    if reply.last || port.shared.leaving.is_cancelled() {
        headers.insert(CONNECTION, HeaderValue::from_static("close"));
    }
    response
}

impl<S: Subscriptions> Port<S> {
    async fn reply(
        &self,
        link: &Link,
        head: &Parts,
        body: Body,
        started: Instant,
        authenticate: &mut Option<HeaderValue>,
    ) -> Reply {
        let Some(target) = Target::of(head.uri.path()) else {
            return Reply::bare(StatusCode::NOT_FOUND).last();
        };
        if head.method != Method::POST {
            return Reply::bare(StatusCode::METHOD_NOT_ALLOWED).last();
        }
        let shared = &self.shared;
        // Loaded once, so the request sees one config to its end.
        let loaded = self.loaded.load_full();
        let signed = match self.signed_in(&loaded, link, &head.headers, authenticate) {
            Ok(signed) => signed,
            Err(refusal) => {
                let peer = link.connection.peer;
                shared.watch.refused(self.sign_in, &refusal, peer);
                let mut reply = match refusal.reason.status() {
                    StatusCode::FORBIDDEN => self.fault(Fault::AccessDenied, None, Charset::Utf8),
                    // A host that gets a 401 to a batch waits far longer.
                    _ if refusal.reason == Reason::NoRoom => {
                        shared.room.refused();
                        self.fault(Fault::TimedOut(NO_ROOM), None, Charset::Utf8)
                    }
                    status => Reply::bare(status),
                };
                // Signing in takes a host two requests at most.
                reply.last |= link.refused.swap(true, Ordering::Relaxed);
                return unread(body, reply).await;
            }
        };
        link.refused.store(false, Ordering::Relaxed);
        let host = (Arc::clone(&signed.credential), signed.host(None).into());
        if !link.signed_in(&host) {
            shared
                .metrics
                .inc_connection_closed(TRANSPORT, "host_connections");
            let reply = self.fault(Fault::TimedOut(TOO_MANY), None, Charset::Utf8);
            return unread(body, reply.last()).await;
        }
        shared
            .watch
            .signed_in(&host, link.connection.peer, &link.agreed);

        let plain = |encoding: &HeaderValue| encoding.as_bytes().eq_ignore_ascii_case(b"identity");
        if !head.headers.get_all(CONTENT_ENCODING).iter().all(plain) {
            let reply = Reply::bare(StatusCode::UNSUPPORTED_MEDIA_TYPE);
            return unread(body, reply).await;
        }
        let length = head.headers.get(CONTENT_LENGTH);
        let length = length.and_then(|length| length.to_str().ok()?.parse().ok());
        let length = length.unwrap_or(MAX_ENVELOPE);
        if length > MAX_ENVELOPE {
            shared.metrics.inc_body_size_rejected(TRANSPORT);
            return Reply::bare(StatusCode::PAYLOAD_TOO_LARGE).last();
        }
        let mut reserved = match shared.pipeline.reserve(length * MEMORY_PER_BYTE) {
            Ok(reserved) => reserved,
            Err(_) => {
                shared.room.refused();
                let reply = self.fault(Fault::TimedOut(NO_ROOM), None, Charset::Utf8);
                return unread(body, reply).await;
            }
        };
        let body = match read(body, length, self.accept.limits.frame).await {
            Ok(body) => body,
            Err(status) => {
                match status {
                    StatusCode::REQUEST_TIMEOUT => shared.metrics.inc_request_timeout(TRANSPORT),
                    StatusCode::PAYLOAD_TOO_LARGE => {
                        shared.metrics.inc_body_size_rejected(TRANSPORT);
                    }
                    _ => {}
                }
                return Reply::bare(status).last();
            }
        };
        shared
            .metrics
            .add_bytes_received(TRANSPORT, body.len() as u64);
        // A host may sign in with nothing to say yet.
        if body.is_empty() {
            return Reply::bare(StatusCode::OK);
        }
        let kind = head.headers.get(CONTENT_TYPE);
        let kind = kind.and_then(|kind| kind.to_str().ok());
        let read = self.read(
            &signed,
            link,
            &loaded.rows,
            target,
            (kind, &body),
            &mut reserved,
        );
        let asked = match read {
            Ok(asked) => asked,
            Err(reply) => return reply,
        };
        drop(body);
        self.act(asked, reserved, started).await
    }

    fn signed_in(
        &self,
        loaded: &Loaded,
        link: &Link,
        headers: &HeaderMap,
        authenticate: &mut Option<HeaderValue>,
    ) -> Result<SignedIn, Refusal> {
        let rows = &loaded.rows;
        if self.sign_in == SignIn::Certificate {
            return rows.certificate(&link.chain, UnixTime::now());
        }
        let check = Check {
            realms: rows.realms(),
            connection: &link.connection,
            skew: loaded.skew,
            now: Timestamp::now(),
        };
        let allow = |at, host: &str| rows.allow(at, host);
        let header = headers.get(AUTHORIZATION);
        let (checked, ours) = kerberos::sign_in(header, &check, allow, &self.shared.replays);
        *authenticate = Some(ours);
        let checked = checked?;
        let credential = rows
            .credential(checked.row)
            .ok_or_else(|| Refusal::new(Reason::Key, "its row is gone"))?;
        self.shared.watch.opened(&credential, checked.age);
        Ok(SignedIn {
            credential,
            sign_in: SignIn::Kerberos,
            names: vec![checked.host],
            expires: None,
        })
    }

    fn fault(&self, fault: Fault<'_>, relates_to: Option<&str>, charset: Charset) -> Reply {
        metrics::counter!("receiver_wec_faults_total", "fault" => fault.label()).increment(1);
        if let Fault::TimedOut(_) = fault {
            self.shared.metrics.record_backpressure();
        }
        Reply::soap(fault.status(), fault.to_xml(relates_to), charset)
    }

    /// `body` as text, with the memory its replaced characters take.
    fn text<'a>(
        &self,
        content_type: Option<&str>,
        body: &'a [u8],
        reserved: &mut Reservation,
    ) -> Result<Decoded<'a>, Reply> {
        let decoded = envelope::decode(body, content_type).map_err(|_| {
            self.shared.metrics.inc_parse_failure(TRANSPORT);
            self.fault(Fault::Unreadable, None, Charset::Utf8)
        })?;
        if decoded.replaced > 0 {
            metrics::counter!("receiver_wec_characters_replaced_total")
                .increment(decoded.replaced as u64);
        }
        // A replacement takes three bytes, in the text and again in a record.
        let bytes = body.len() + 2 * decoded.text.len();
        let raised = self.shared.pipeline.raise(reserved, bytes, Growth::Ahead);
        raised.map_err(|_| {
            self.shared.room.refused();
            self.fault(Fault::TimedOut(NO_ROOM), None, decoded.charset)
        })?;
        Ok(decoded)
    }

    /// What `body`, of its content type, asks for, or the answer to one that asks for nothing we have.
    fn read(
        &self,
        signed: &SignedIn,
        link: &Link,
        rows: &Rows,
        target: Target<'_>,
        (content_type, body): (Option<&str>, &[u8]),
        reserved: &mut Reservation,
    ) -> Result<Asked, Reply> {
        let unreadable = |relates_to, charset| {
            self.shared.metrics.inc_parse_failure(TRANSPORT);
            self.fault(Fault::Unreadable, relates_to, charset)
        };
        let decoded = self.text(content_type, body, reserved)?;
        let charset = decoded.charset;
        let envelope = envelope::read(&decoded.text).map_err(|_| unreadable(None, charset))?;
        let relates_to = envelope.message_id.as_deref();
        let fault = |fault| self.fault(fault, relates_to, charset);
        if let Some(block) = &envelope.not_understood {
            return Err(fault(Fault::NotUnderstood(block)));
        }
        let machine = envelope.machine_id.as_deref().unwrap_or_default();
        if machine.len() > LONGEST_MACHINE {
            let detail = format!("its MachineID is over {LONGEST_MACHINE} bytes");
            let refusal = Refusal::new(Reason::MachineId, detail).from(signed.host(None));
            let peer = link.connection.peer;
            self.shared.watch.refused(self.sign_in, &refusal, peer);
            return Err(fault(Fault::AccessDenied));
        }
        let sender = Sender {
            credential: Arc::clone(&signed.credential),
            host: signed.host(Some(machine)).into(),
            machine: machine.to_lowercase().into(),
        };
        let version = envelope.identifier.as_deref().unwrap_or_default();
        let version = version.strip_prefix("uuid:").unwrap_or(version);
        // As we write a GUID.
        let version = version.to_ascii_uppercase();
        let find = |id| self.shared.subscriptions.find(&sender, id, &version);
        let known = |id| find(id).ok_or_else(|| fault(Fault::TimedOut(NOT_KNOWN)));
        let hourly = |kind| {
            self.shared
                .watch
                .host_due(&sender.credential, &sender.host, kind)
        };
        let note = |name, note| What::Note {
            name,
            version: version.clone(),
            note,
        };

        let what = match (envelope.message, target) {
            (Message::Identify, _) => What::Identify,
            (Message::Fault { subcode, reason }, _) => {
                if hourly("fault") {
                    let host = &*sender.host;
                    let subcode = brief(subcode.unwrap_or_default());
                    let reason = brief(reason.unwrap_or_default());
                    warn!(host, subcode, reason, "wec: a host rejects what we sent");
                }
                What::Rejected(envelope.relates_to.map(String::from))
            }
            (
                Message::Enumerate {
                    optimize,
                    max_elements,
                },
                Target::Manager,
            ) => {
                let to = envelope.to.as_deref().unwrap_or_default();
                let Some(base) = callback(to, &link.given) else {
                    if hourly("address") {
                        let (host, to) = (&*sender.host, brief(to));
                        warn!(
                            host,
                            to, "wec: a host dialled a name our certificate doesn't have"
                        );
                    }
                    return Err(unreadable(relates_to, charset));
                };
                let sign_in = match self.sign_in {
                    SignIn::Kerberos => DeliverySignIn::Kerberos,
                    SignIn::Certificate => {
                        let watch = &self.shared.watch;
                        watch.renewed(&signed.credential, signed.host(None), signed.expires);
                        rows.issuer(&signed.credential, &link.chain, UnixTime::now())
                            .map(DeliverySignIn::Certificate)
                            .ok_or_else(|| fault(Fault::AccessDenied))?
                    }
                };
                What::Enumerate {
                    base,
                    sign_in,
                    room: envelope.max_envelope.unwrap_or(MAX_ENVELOPE),
                    most: optimize.then_some(max_elements),
                }
            }
            (Message::Events(events), Target::Subscription(id, run)) => {
                let name = known(id)?;
                // An acknowledgement has to name the batch (DSP0226 R10.7-3).
                if relates_to.is_none() {
                    return Err(unreadable(None, charset));
                }
                let batch = Batch {
                    subscription: name,
                    version: version.clone(),
                    run: run.to_owned(),
                    bookmark: envelope.bookmark.and_then(Bookmark::parse),
                    events: Vec::new(),
                    sender: sender.clone(),
                };
                let own = reserved.bytes();
                let has_room = |events: usize| {
                    let bytes = own + events * EVENT_MEMORY;
                    let pipeline = &self.shared.pipeline;
                    pipeline.raise(reserved, bytes, Growth::Ahead).is_ok()
                };
                let entries = entries(batch, events, signed.sign_in, has_room);
                let (batch, records, dropped) = entries.map_err(|why| match why {
                    Fault::Unreadable => unreadable(relates_to, charset),
                    why => {
                        self.shared.room.refused();
                        fault(why)
                    }
                })?;
                What::Batch {
                    batch,
                    records,
                    dropped,
                    hold: hold(envelope.timeout),
                }
            }
            (Message::Heartbeat, Target::Subscription(id, _)) => {
                note(Some(known(id)?), Note::Heartbeat)
            }
            (Message::Dropped(total), Target::Subscription(id, _)) => {
                note(Some(known(id)?), Note::Dropped(total))
            }
            (Message::SubscriptionEnd(status), Target::Subscription(id, _)) => {
                if hourly("ended") {
                    let (host, status) = (&*sender.host, brief(status.unwrap_or_default()));
                    info!(host, status, "wec: a host ended a subscription");
                }
                note(find(id), Note::Ended)
            }
            _ => return Err(fault(Fault::ActionNotSupported(&envelope.action))),
        };
        Ok(Asked {
            relates_to: relates_to.map(str::to_owned),
            charset,
            sender,
            what,
        })
    }

    async fn act(&self, asked: Asked, held: Reservation, started: Instant) -> Reply {
        let subscriptions = &self.shared.subscriptions;
        let Asked {
            relates_to,
            charset,
            sender,
            what,
        } = asked;
        let relates_to = relates_to.as_deref();
        let ok = |text| Reply::soap(StatusCode::OK, text, charset);
        let fault = |fault| self.fault(fault, relates_to, charset);
        match what {
            What::Identify => ok(reply::identify()),
            What::Enumerate {
                base,
                sign_in,
                room,
                most,
            } => {
                let Some(most) = most else {
                    return fault(Fault::NoPull);
                };
                match subscriptions.offers(&sender, &sign_in, most, room).await {
                    Ok(offers) => ok(reply::enumerate(relates_to, &base, &sign_in, &offers)),
                    Err(why) => {
                        let (credential, host) = (&sender.credential, &*sender.host);
                        if matches!(why, Fault::TimedOut(NAME_TAKEN))
                            && self.shared.watch.host_due(credential, host, "machines")
                        {
                            warn!(
                                host,
                                machine = brief(&sender.machine),
                                "wec: bookmarks.max_machines computers use this host's name already"
                            );
                        }
                        fault(why)
                    }
                }
            }
            What::Batch {
                batch,
                records,
                dropped,
                hold,
            } => {
                let (name, version) = (&batch.subscription, &batch.version);
                self.shared.watch.dropped(&sender, name, &dropped);
                if let Some(total) = dropped.last() {
                    let note = Note::Dropped(*total);
                    subscriptions.noted(&sender, name, version, note).await;
                }
                match self.batch(batch, records, held, started + hold).await {
                    Ok(()) => ok(reply::ack(relates_to)),
                    Err(why) => fault(Fault::TimedOut(why)),
                }
            }
            What::Note {
                name,
                version,
                note,
            } => {
                if let Some(name) = name {
                    if let Note::Dropped(total) = note {
                        self.shared.watch.dropped(&sender, &name, &[total]);
                    }
                    subscriptions.noted(&sender, &name, &version, note).await;
                }
                ok(reply::ack(relates_to))
            }
            What::Rejected(message_id) => {
                if let Some(message_id) = message_id {
                    subscriptions.rejected(&sender, &message_id).await;
                }
                Reply::bare(StatusCode::ACCEPTED)
            }
        }
    }

    /// Send on what `batch` has that isn't stored yet, and wait until `ends` for
    /// it to be.
    async fn batch(
        &self,
        batch: Batch,
        mut records: Vec<Bytes>,
        held: Reservation,
        ends: Instant,
    ) -> Result<(), Later> {
        // Refused or not, it can show that a log began again.
        let stored = self.shared.subscriptions.stored(&batch).await;
        if self.shared.pipeline.takes_windows().is_none() {
            return Err(TURNED_OFF);
        }
        let mut stored = stored.into_iter();
        records.retain(|_| !stored.next().unwrap_or(false));
        let bytes = records.iter().map(Bytes::len).sum();
        let claim = Room::claim(&self.shared, &batch, bytes).ok_or(STILL_WAITING)?;
        let (tell, told) = oneshot::channel();
        let shared = Arc::clone(&self.shared);
        let (sender, name) = (batch.sender.clone(), Arc::clone(&batch.subscription));
        let offered = offer(Arc::clone(&shared), sender, name, records, held, ends);
        let settled = settle(claim, batch, offered, ends, tell);
        shared.batches.spawn(settled);
        told.await.unwrap_or(Err(NOT_CONFIRMED))
    }
}

/// Offer `records` to the pipeline until every destination has confirmed them,
/// starting no new offer past `ends`.
async fn offer<S: Subscriptions>(
    shared: Arc<Shared<S>>,
    sender: Sender,
    subscription: Arc<str>,
    records: Vec<Bytes>,
    mut held: Reservation,
    ends: Instant,
) -> Result<(), Later> {
    let ingest = Ingest::sent(Principal::Credential(Arc::clone(&sender.credential)));
    let mut failures = 0;
    let mut offered = Offered::default();
    let turn = Some(shared.pipeline.takes_windows().ok_or(TURNED_OFF)?);
    loop {
        if Instant::now() >= ends || shared.over.is_cancelled() {
            return Err(NOT_CONFIRMED);
        }
        let outcome = shared
            .pipeline
            .offer_same(&mut held, &records, &shared.acks, &mut offered, &ingest)
            .await
            .ok_or(CHANGED)?;
        // A reload may have changed the routes to ones that lose events.
        if shared.pipeline.takes_windows() != turn {
            return Err(TURNED_OFF);
        }
        let Some(e) = outcome.unavailable else {
            if outcome.rejected == 0 {
                return Ok(());
            }
            if shared
                .watch
                .host_due(&sender.credential, &sender.host, "refused")
            {
                let error = outcome.first_rejection.map(|e| e.to_string());
                error!(
                    host = %sender.host,
                    %subscription,
                    error,
                    "wec: an event can be neither stored nor dead-lettered, so its batch is refused"
                );
            }
            return Err(REFUSED);
        };
        if matches!(e, Error::Buffer(_)) {
            shared.room.refused();
        }
        shared.metrics.record_backpressure();
        failures += 1;
        sleep_until(ends.min(Instant::now() + Backoff::TRANSIENT.delay(failures))).await;
    }
}

/// Tell the host, and the subscription, how the batch `offered` ends. Past
/// `ends` the host hears that it didn't, and one confirmed after that is late.
pub(super) async fn settle<S: Subscriptions>(
    claim: Claim<S>,
    batch: Batch,
    offered: impl Future<Output = Result<(), Later>>,
    ends: Instant,
    tell: oneshot::Sender<Result<(), Later>>,
) {
    let shared = &claim.shared;
    let subscriptions = &shared.subscriptions;
    tokio::pin!(offered);
    let in_time = tokio::select! {
        biased;
        ended = &mut offered => Some(ended),
        () = sleep_until(ends) => None,
        () = shared.over.cancelled() => None,
    };
    if in_time == Some(Ok(())) {
        // A log that began again has to be known of before the host goes on.
        let settled = tokio::select! {
            biased;
            () = subscriptions.confirmed(batch, tell.is_closed()) => Ok(()),
            () = sleep_until(ends) => Err(NOT_CONFIRMED),
            () = shared.over.cancelled() => Err(NOT_CONFIRMED),
        };
        let _ = tell.send(settled);
        return;
    }
    subscriptions.refused(&batch).await;
    let _ = tell.send(Err(in_time.and_then(Result::err).unwrap_or(NOT_CONFIRMED)));
    if in_time.is_none() && offered.await.is_ok() {
        subscriptions.confirmed(batch, true).await;
    }
}

/// A batch, its records and the totals its host gave.
type Entries = (Batch, Vec<Bytes>, Vec<Option<u64>>);

/// The events of `batch`, each as it goes on, with the total of each notice that
/// the host dropped one, or the fault for what can't be read to its end. `has_room`
/// says whether there's memory for this many.
fn entries(
    mut batch: Batch,
    events: Events<'_>,
    sign_in: SignIn,
    mut has_room: impl FnMut(usize) -> bool,
) -> Result<Entries, Fault<'static>> {
    let mut records = Vec::new();
    let mut dropped = Vec::new();
    let mut slots = Slots::new();
    let mut channels: BTreeSet<Arc<str>> = BTreeSet::new();
    for event in events {
        let count = records.len() + dropped.len();
        if count == MOST_EVENTS {
            return Err(Fault::Unreadable);
        }
        if count.is_multiple_of(EVENTS_AT_ONCE) && !has_room(count + EVENTS_AT_ONCE) {
            return Err(Fault::TimedOut(NO_ROOM));
        }
        let xml = match event.map_err(|_| Fault::Unreadable)? {
            Event::Xml(xml) => xml,
            Event::Dropped(total) => {
                dropped.push(total);
                continue;
            }
        };
        let system = System::read(&xml, &mut slots);
        let parse_error = system.is_none().then_some("no System element");
        if parse_error.is_some() {
            let subscription = batch.subscription.to_string();
            metrics::counter!("receiver_wec_unparsed_events_total", "subscription" => subscription)
                .increment(1);
        }
        let system = system.unwrap_or_default();
        let host_match = if system.one_computer {
            HostMatch::of(&system.computer, &batch.sender.host, sign_in)
        } else {
            HostMatch::None
        };
        let record = Record {
            message: &xml,
            winlog: Winlog {
                computer_name: &system.computer,
                channel: &system.channel,
                provider_name: &system.provider,
                event_id: &system.event_id,
                record_id: &system.record_id,
            },
            wec: Provenance {
                subscription: &batch.subscription,
                host: &batch.sender.host,
                sign_in: sign_in.label(),
                host_match: host_match.label(),
                parse_error,
            },
        };
        let record = sonic_rs::to_vec(&record).map_err(|_| Fault::Unreadable)?;
        records.push(record.into());
        let hash = digest(&SHA256, xml.as_bytes());
        let channel = system.channel.to_lowercase();
        let known = channels.get(&*channel).cloned();
        let channel = known.unwrap_or_else(|| {
            let channel: Arc<str> = channel.into();
            channels.insert(Arc::clone(&channel));
            channel
        });
        batch.events.push(Seen {
            channel,
            record: system.record_id.parse().ok(),
            hash: hash.as_ref().first_chunk().copied().unwrap_or_default(),
        });
    }
    Ok((batch, records, dropped))
}

/// How long an answer may wait for a host that waits `timeout`.
fn hold(timeout: Option<Duration>) -> Duration {
    timeout.map_or(LONGEST_HOLD, |timeout| {
        let hold = timeout.saturating_sub(HOLD_MARGIN).max(timeout / 2);
        hold.min(LONGEST_HOLD)
    })
}

/// The scheme, name and port of the URL a host dialled, `None` for a name the
/// certificate it was `given` doesn't have.
pub(super) fn callback(to: &str, given: &CertifiedKey) -> Option<String> {
    let uri: Uri = to.parse().ok()?;
    let name = uri.host().filter(|_| uri.scheme_str() == Some("https"))?;
    let certificate = ParsedCertificate::try_from(given.cert.first()?).ok()?;
    verify_server_name(&certificate, &ServerName::try_from(name).ok()?).ok()?;
    Some(match uri.port_u16() {
        Some(port) => format!("https://{name}:{port}"),
        None => format!("https://{name}"),
    })
}

/// `reply`, once what the host still sends has been thrown away, so that it
/// hears the answer. The connection ends when that takes too long.
async fn unread(body: Body, reply: Reply) -> Reply {
    match read(body, 0, DISCARD).await {
        Ok(_) => reply,
        Err(_) => reply.last(),
    }
}

/// The whole of `body`, given `limit` to arrive, keeping no more than `keep`
/// bytes. An error is the status for one that's late, cut short or too long.
async fn read(body: Body, keep: usize, limit: Duration) -> Result<Vec<u8>, StatusCode> {
    let late = Instant::now() + limit;
    let mut whole = Vec::with_capacity(keep);
    let mut taken = 0_usize;
    let mut parts = body.into_data_stream();
    while let Some(part) = timeout_at(late, parts.next())
        .await
        .map_err(|_| StatusCode::REQUEST_TIMEOUT)?
    {
        let part = part.map_err(|_| StatusCode::BAD_REQUEST)?;
        taken = taken.saturating_add(part.len());
        if taken > MAX_ENVELOPE {
            return Err(StatusCode::PAYLOAD_TOO_LARGE);
        }
        if keep > 0 {
            whole.extend_from_slice(&part);
        }
    }
    Ok(whole)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_path_is_taken_in_any_case_and_no_further_than_it_goes() {
        let cases = [
            ("/wsman", Some(Target::Root)),
            ("/WSMan/", Some(Target::Root)),
            ("/wsman/SubscriptionManager/WEC", Some(Target::Manager)),
            ("/WSMAN/SUBSCRIPTIONMANAGER/wec/", Some(Target::Manager)),
            (
                "/wsman/subscriptions/A-1",
                Some(Target::Subscription("A-1", "")),
            ),
            (
                "/wsman/Subscriptions/a/",
                Some(Target::Subscription("a", "")),
            ),
            ("/wsman/subscriptions/", None),
            (
                "/wsman/subscriptions/a/0123456789abcdef",
                Some(Target::Subscription("a", "0123456789abcdef")),
            ),
            ("/wsman/subscriptions/a/0123456789abcdef0", None),
            ("/wsman/subscriptions/a/b/c", None),
            ("/wsman/subscriptions//b", None),
            ("/wsmanx", None),
            ("/wsma\u{e9}", None),
            ("/", None),
            ("", None),
        ];
        for (path, want) in cases {
            assert_eq!(Target::of(path), want, "{path}");
        }
    }

    #[test]
    fn a_hold_ends_before_the_host_gives_up() {
        // (what the host waits, what we hold, both in milliseconds)
        let cases = [
            (None, 55_000),
            (Some(60_000), 55_000),
            (Some(3_600_000), 55_000),
            (Some(20_000), 15_000),
            (Some(6_000), 3_000),
            (Some(500), 250),
            (Some(0), 0),
        ];
        for (timeout, want) in cases {
            let timeout = timeout.map(Duration::from_millis);
            assert_eq!(hold(timeout), Duration::from_millis(want), "{timeout:?}");
        }
    }

    /// What becomes of a batch of `count` events of `xml`, with room for `room`.
    fn read_all(xml: &str, count: usize, room: usize) -> Result<Entries, Fault<'static>> {
        let events = format!("<w:Event><![CDATA[{xml}]]></w:Event>").repeat(count);
        let text = format!(
            r#"<s:Envelope xmlns:s="{}" xmlns:a="{}" xmlns:w="{}"><s:Header><a:Action>{}/Events</a:Action></s:Header><s:Body><w:Events>{events}</w:Events></s:Body></s:Envelope>"#,
            envelope::SOAP,
            envelope::ADDRESSING,
            envelope::WSMAN,
            envelope::WSMAN_BASE,
        );
        let Message::Events(events) = envelope::read(&text).unwrap().message else {
            panic!("no batch")
        };
        let batch = Batch {
            sender: Sender {
                credential: "acme-windows".into(),
                host: "srv1.corp.acme.example".into(),
                machine: "srv1".into(),
            },
            subscription: "windows".into(),
            version: "V1".to_owned(),
            run: String::new(),
            bookmark: None,
            events: Vec::new(),
        };
        entries(batch, events, SignIn::Kerberos, |own| own <= room)
    }

    /// A batch has an end, and room is asked for before it's taken.
    #[test]
    fn a_batch_has_so_many_events_and_room_for_them() {
        let read = |count, room| read_all("<Event/>", count, room).map(|(_, all, _)| all.len());
        assert_eq!(read(MOST_EVENTS, MOST_EVENTS), Ok(MOST_EVENTS));
        assert_eq!(
            read(MOST_EVENTS + 1, usize::MAX).err(),
            Some(Fault::Unreadable)
        );
        assert_eq!(read(EVENTS_AT_ONCE, EVENTS_AT_ONCE), Ok(EVENTS_AT_ONCE));
        let refused = read(EVENTS_AT_ONCE + 1, EVENTS_AT_ONCE);
        assert_eq!(refused.err(), Some(Fault::TimedOut(NO_ROOM)));
    }

    fn sent(xml: &str) -> (Seen, serde_json::Value) {
        let (mut batch, records, _) = read_all(xml, 1, MOST_EVENTS).unwrap();
        let record = serde_json::from_slice(&records[0]).unwrap();
        (batch.events.remove(0), record)
    }

    #[test]
    fn a_record_says_what_the_event_does_and_who_sent_it() {
        let event = |computer: &str| {
            format!(
                "<Event><System><Provider Name='Microsoft-Windows-Security-Auditing'/><EventID>4688</EventID><EventRecordID>91</EventRecordID><Channel>Security</Channel>{computer}</System></Event>"
            )
        };
        // (the event's Computer, host_match)
        let cases = [
            ("<Computer>SRV1.corp.acme.example</Computer>", "full"),
            ("<Computer>srv1.other.example</Computer>", "short"),
            ("<Computer>dc1.corp.acme.example</Computer>", "none"),
            (
                "<Computer>srv1.corp.acme.example</Computer><Computer>dc1</Computer>",
                "none",
            ),
            ("", "none"),
        ];
        for (computer, host_match) in cases {
            let xml = event(computer);
            let (seen, record) = sent(&xml);
            assert_eq!(record["message"], xml, "as it came");
            assert_eq!(
                record["wec"],
                json!({
                    "subscription": "windows", "host": "srv1.corp.acme.example",
                    "sign_in": "kerberos", "host_match": host_match,
                }),
                "{computer}"
            );
            assert_eq!(record["winlog"]["channel"], "Security");
            assert_eq!(record["winlog"]["event_id"], "4688");
            assert_eq!(record["winlog"]["record_id"], "91");
            let provider = &record["winlog"]["provider_name"];
            assert_eq!(provider, "Microsoft-Windows-Security-Auditing");
            assert_eq!((&*seen.channel, seen.record), ("security", Some(91)));
        }

        let (seen, record) = sent("not an event");
        assert_eq!(record["message"], "not an event");
        assert_eq!(record["winlog"]["channel"], "");
        assert_eq!(record["wec"]["parse_error"], "no System element");
        assert_eq!(record["wec"]["host_match"], "none");
        assert_eq!(seen.record, None);
        assert_ne!(seen.hash, sent("not one either").0.hash);
    }
}
