//! Send core. All protocol state lives in [`TxCore`] and changes only in its synchronous
//! methods; its async methods only await the lower layer's waits (`room`, `alloc`,
//! `delivered`) and then call those.
//!
//! A message is **accepted** at one synchronous step, and from then on it goes out whole and
//! alone: a message that fits one frame when its frame is sealed, a longer one when it is
//! copied into the core's buffer, whose fragments then go out from an offset. Dropping a send
//! before acceptance sends nothing of its message; after, the next send, close or receive
//! finishes it first. No other message's bytes ever enter it.
//!
//! Each frame is emitted as: wait for room, wait for a frame, then (sync) header, payload,
//! mask, seal, `try_send`; a one-frame message skips the room wait, as TCP usually has room.
//! A sealed frame TCP refuses waits in a one-frame slot for room and goes out before anything
//! else, so a sealed frame (and its TLS sequence number) is never lost.

// A new variant must be decided at every match.
#![warn(clippy::wildcard_enum_match_arm)]

use core::future::{Future, poll_fn};
use core::pin::pin;
use core::task::Poll;

use rand::Rng;
use rand::rngs::StdRng;

use switch_tls::TxFrame;

use crate::lower::PlainTx;
use crate::rx::{Config, Control, Kind, ProtocolError, Role, close_sendable, grow};

const CONT: u8 = 0;
const TEXT: u8 = 1;
const BINARY: u8 = 2;
const CLOSE: u8 = 8;
const PONG: u8 = 10;
const FIN: u8 = 0x80;

/// Why a connection failed, inside `Error::Failed`.
///
/// A stored failure is kept. A send-side `Dead` need not be stored: `recv` can still parse
/// buffered input, find the peer's WebSocket close frame and return `Ok(None)`. Before reporting a
/// stored failure, `recv` waits for owed output to be delivered or the connection to end.
/// If the peer may still be sending, call `linger` before dropping to avoid a reset.
///
/// | Failure | Cause | Sent before it is reported |
/// |---|---|---|
/// | `Protocol(e)` | The peer broke the WebSocket protocol. | close_notify (over TLS) and FIN; no WebSocket close frame. |
/// | `PeerEof` | The peer's close_notify, or a FIN without TLS, came before its WebSocket close frame. | close_notify (over TLS) and FIN. |
/// | `Tls(Truncated)` | Over TLS: TCP ended without close_notify. | FIN. |
/// | `Tls(Tls(e))` | Over TLS: a record from the peer failed. | The TLS alert and FIN. |
/// | `Dead` | The socket closed or reset before the peer's WebSocket close frame, or was dead at setup. A reset after the peer's WebSocket close frame is a clean end. | Nothing. |
#[derive(Clone, Debug, PartialEq)]
pub enum Failure {
    /// The peer broke the WebSocket protocol; no WebSocket close frame is sent.
    Protocol(ProtocolError),
    /// The peer ended its stream before its WebSocket close.
    PeerEof,
    /// Over TLS: a record from the peer failed (its alert is sent, no close_notify), or TCP
    /// ended without close_notify.
    Tls(switch_tls::Error),
    /// The socket closed or reset: nothing more is sent.
    Dead,
}

impl From<core::convert::Infallible> for Failure {
    fn from(e: core::convert::Infallible) -> Self {
        match e {}
    }
}

impl From<switch_tls::Error> for Failure {
    fn from(e: switch_tls::Error) -> Self {
        Failure::Tls(e)
    }
}

/// Why `send` or `close` refused; nothing changed.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum TxError {
    /// A close is queued or sent (RFC 6455 §5.5.1).
    Closed,
    Failed(Failure),
    TooBig { max_send: usize },
    InvalidText,
    InvalidClose,
}

/// Header bytes for a `len`-byte payload, minimal length encoding (RFC 6455 §5.2).
fn header_len(len: usize, masked: bool) -> usize {
    let ext = if len <= 125 {
        0
    } else if len <= 0xffff {
        2
    } else {
        8
    };
    2 + ext + if masked { 4 } else { 0 }
}

/// Bytes of the largest WebSocket control frame `role` sends: 125 B of payload and its header
/// (masked as a client). Every frame's plaintext room must carry it.
pub(crate) fn max_control_frame(role: Role) -> usize {
    header_len(125, role == Role::Client) + 125
}

/// The most payload one frame of `room` bytes carries.
fn frame_cap(room: usize, masked: bool) -> usize {
    let fit = |max| room.saturating_sub(header_len(max, masked)).min(max);
    fit(125).max(fit(0xffff)).max(fit(usize::MAX))
}

/// Writes one frame (first byte `b0`, `payload`) at `room[..]`, masked with `mask` if a client.
/// `room` is exactly `header_len(payload.len(), masked) + payload.len()` bytes.
fn write_frame(room: &mut [u8], b0: u8, payload: &[u8], mask: Option<[u8; 4]>) {
    let len = payload.len();
    let h = header_len(len, mask.is_some());
    let m = if mask.is_some() { 0x80 } else { 0 };
    room[0] = b0;
    let key_at = if len <= 125 {
        room[1] = m | len as u8;
        2
    } else if len <= 0xffff {
        room[1] = m | 126;
        room[2..4].copy_from_slice(&(len as u16).to_be_bytes());
        4
    } else {
        room[1] = m | 127;
        room[2..10].copy_from_slice(&(len as u64).to_be_bytes());
        10
    };
    match mask {
        Some(k) => {
            room[key_at..key_at + 4].copy_from_slice(&k);
            crate::mask::copy_masked(&mut room[h..h + len], payload, k);
        }
        None => room[h..h + len].copy_from_slice(payload),
    }
}

/// The data message being sent from `buf`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Out {
    Idle,
    /// `buf[offset..]` is still to go; offset > 0 means the next fragment is a continuation.
    Large { kind: Kind, offset: usize },
}

/// Our close frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Local {
    Open,
    /// To send once the message in `buf` is out.
    Queued(Control),
    /// Sealed (it may still wait in `unsent`).
    Sent,
    /// No further close frame will be sent (a failure or `abandon`); one already sealed may
    /// still wait in `unsent`.
    Abandoned,
}

/// The peer's close frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Peer {
    Open,
    Closed,
}

/// The transport's end: close_notify (TLS), FIN, its delivery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum End {
    Open,
    /// close_notify sealed (it may still wait in `unsent`).
    Notify,
    /// FIN sent; waiting for its delivery.
    Fin,
    Delivered,
    /// The socket died: nothing is sent any more.
    Dead,
}

/// What the shell waits for next, in this order: the refused frame, the lower layer's own
/// records, a pong, the next fragment, our close, the end of the transport.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Job {
    Idle,
    /// `room(len)`, then [`TxCore::resend`].
    Resend(usize),
    /// `room(len)`, then a frame, then [`TxCore::emit`] it.
    Frame(usize, Work),
    /// [`TxCore::fin`] (no wait).
    Fin,
    /// `delivered`, then [`TxCore::delivered`].
    Delivered,
}

/// What a `Job::Frame` carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Work {
    Pending,
    Pong,
    Fragment,
    Close,
    Notify,
}

/// [`TxCore::snapshot`].
#[cfg(test)]
#[derive(Debug, PartialEq)]
pub(crate) struct Snapshot {
    job: Job,
    unsent: Option<usize>,
    out: Out,
    pub(crate) buf: Vec<u8>,
    pong: Option<Control>,
    pub(crate) local: Local,
    peer: Peer,
    end: End,
    failed: Option<Failure>,
}

/// The send core over lower layer `L`.
pub(crate) struct TxCore<L: PlainTx> {
    lower: L,
    /// Mask source; `Some` iff client role.
    rng: Option<StdRng>,
    /// The largest message `send` accepts.
    max_send: usize,
    /// A sealed frame TCP refused, and the room its job waited for (lower records wait for a
    /// whole frame's room, their length not known before sealing; close_notify for its own).
    unsent: Option<(L::Sealed, usize)>,
    out: Out,
    buf: Vec<u8>,
    /// The newest ping's payload, owed as a pong.
    pong: Option<Control>,
    local: Local,
    peer: Peer,
    end: End,
    failed: Option<Failure>,
}

impl<L: PlainTx> TxCore<L> {
    /// Panics if one frame cannot carry the largest control frame (setup checks this).
    pub(crate) fn new(lower: L, config: &Config) -> TxCore<L> {
        let role = config.role;
        assert!(lower.plain().1 >= max_control_frame(role), "frame room below a control frame");
        TxCore {
            lower,
            rng: (role == Role::Client).then(rand::make_rng),
            max_send: config.limits.max_send,
            unsent: None,
            out: Out::Idle,
            buf: Vec::new(),
            pong: None,
            local: Local::Open,
            peer: Peer::Open,
            end: End::Open,
            failed: None,
        }
    }

    /// The receive path decrypts through the TLS connection this owns.
    pub(crate) fn lower_mut(&mut self) -> &mut L {
        &mut self.lower
    }

    pub(crate) fn failed(&self) -> Option<&Failure> {
        self.failed.as_ref()
    }

    /// The peer's close arrived.
    pub(crate) fn peer_closed(&self) -> bool {
        self.peer == Peer::Closed
    }

    pub(crate) fn end(&self) -> End {
        self.end
    }

    fn masked(&self) -> bool {
        self.rng.is_some()
    }

    fn mask(&mut self) -> Option<[u8; 4]> {
        self.rng.as_mut().map(|r| r.next_u32().to_ne_bytes())
    }

    fn room(&self) -> usize {
        self.lower.plain().1
    }

    fn control_len(&self, p: &Control) -> usize {
        header_len(p.bytes().len(), self.masked()) + p.bytes().len()
    }

    /// The next fragment's payload length.
    fn fragment_len(&self, offset: usize) -> usize {
        (self.buf.len() - offset).min(frame_cap(self.room(), self.masked()))
    }

    /// Our close is out, or we will send none: the transport may end once the peer's close
    /// came too (or at once when abandoned).
    fn ending(&self) -> bool {
        match self.local {
            Local::Abandoned => true,
            Local::Sent => self.peer == Peer::Closed,
            Local::Open | Local::Queued(_) => false,
        }
    }

    /// The close_notify the transport ends with, as its plaintext length (what its room waits
    /// for): TLS, unless a TLS failure (its alert ends it).
    fn notify(&self) -> Option<usize> {
        match &self.failed {
            Some(Failure::Tls(_)) => None,
            None | Some(Failure::Protocol(_) | Failure::PeerEof | Failure::Dead) => L::CLOSE_RECORD_LEN,
        }
    }

    pub(crate) fn next_job(&self) -> Job {
        // Job 0: once dead nothing is sent, whatever is still stored.
        if self.end == End::Dead {
            return Job::Idle;
        }
        if let Some((_, len)) = &self.unsent {
            return Job::Resend(*len);
        }
        // Records the lower layer queues once close_notify is sealed are never sent.
        if self.end == End::Open && self.lower.has_pending() {
            return Job::Frame(self.room(), Work::Pending);
        }
        if let Some(p) = &self.pong {
            return Job::Frame(self.control_len(p), Work::Pong);
        }
        if let Out::Large { offset, .. } = self.out {
            let n = self.fragment_len(offset);
            return Job::Frame(header_len(n, self.masked()) + n, Work::Fragment);
        }
        if let Local::Queued(c) = &self.local {
            return Job::Frame(self.control_len(c), Work::Close);
        }
        match self.end {
            End::Open if self.ending() => match self.notify() {
                Some(len) => Job::Frame(len, Work::Notify),
                None => Job::Fin,
            },
            End::Open | End::Delivered | End::Dead => Job::Idle,
            End::Notify => Job::Fin,
            End::Fin => Job::Delivered,
        }
    }

    /// Hands `s` (carrying `len` plaintext bytes) to TCP, or keeps it for `resend`.
    fn put(&mut self, s: L::Sealed, len: usize) {
        if let Err(s) = self.lower.try_send(s) {
            self.unsent = Some((s, len));
        }
    }

    /// After `room` for the refused frame: send it. Refused again only if the socket died,
    /// which the next `room` reports.
    pub(crate) fn resend(&mut self) {
        if let Some((s, len)) = self.unsent.take() {
            self.put(s, len);
        }
    }

    /// Seals `len` bytes of `f` and sends them; a seal error fails the connection (a TLS
    /// sender refusing after a failure, or a record lost below).
    fn seal_put(&mut self, f: L::Frame, len: usize) {
        match self.lower.seal(f, len) {
            Ok(s) => self.put(s, len),
            Err(_) => self.broken(),
        }
    }

    /// Writes one frame into `f` at the lower layer's head and sends it.
    fn frame(&mut self, mut f: L::Frame, b0: u8, payload: &[u8]) {
        let head = self.lower.plain().0;
        let len = header_len(payload.len(), self.masked()) + payload.len();
        let mask = self.mask();
        write_frame(&mut f.room_mut()[head..head + len], b0, payload, mask);
        self.seal_put(f, len);
    }

    /// After `room` and a frame for `Job::Frame(len, work)`, which `next_job` returned
    /// (nothing changed since): fills, seals and sends it.
    pub(crate) fn emit(&mut self, mut f: L::Frame, len: usize, work: Work) {
        debug_assert_eq!(self.next_job(), Job::Frame(len, work), "the shell raced the core");
        match work {
            Work::Pending => match self.lower.take_pending(f) {
                Ok(Some(s)) => self.put(s, len),
                Ok(None) => {}
                Err(_) => self.broken(),
            },
            Work::Notify => match self.lower.seal_close(f) {
                Ok(Some(s)) => {
                    self.end = End::Notify;
                    self.put(s, len);
                }
                Ok(None) => self.end = End::Notify,
                Err(_) => self.broken(),
            },
            Work::Pong => {
                let p = self.pong.take().expect("a pong job");
                self.frame(f, FIN | PONG, p.bytes());
            }
            Work::Close => {
                let Local::Queued(c) = self.local else { unreachable!("a close job") };
                self.local = Local::Sent;
                self.frame(f, FIN | CLOSE, c.bytes());
            }
            Work::Fragment => {
                let Out::Large { kind, offset } = self.out else { unreachable!("a fragment job") };
                let n = self.fragment_len(offset);
                let end = offset + n;
                let op = if offset > 0 {
                    CONT
                } else {
                    match kind {
                        Kind::Text => TEXT,
                        Kind::Binary => BINARY,
                    }
                };
                let b0 = if end == self.buf.len() { FIN | op } else { op };
                self.out = if end == self.buf.len() { Out::Idle } else { Out::Large { kind, offset: end } };
                let head = self.lower.plain().0;
                let h = header_len(n, self.masked());
                let mask = self.mask();
                write_frame(&mut f.room_mut()[head..head + h + n], b0, &self.buf[offset..end], mask);
                self.seal_put(f, h + n);
            }
        }
    }

    /// FIN, with nothing left to send before it.
    pub(crate) fn fin(&mut self) {
        self.lower.shutdown();
        self.end = End::Fin;
    }

    /// Our FIN (or the connection's end) reached the peer.
    pub(crate) fn delivered(&mut self) {
        if self.end == End::Fin {
            self.end = End::Delivered;
        }
    }

    /// The newest ping's payload, owed as a pong while we may still send.
    pub(crate) fn ping(&mut self, p: &[u8]) {
        if self.local == Local::Open {
            self.pong = Some(Control::new(p));
        }
    }

    /// The peer's close arrived: echo `echo` unless our own close is queued or out.
    pub(crate) fn peer_close(&mut self, echo: &[u8]) {
        self.peer = Peer::Closed;
        if self.local == Local::Open {
            self.local = Local::Queued(Control::new(echo));
        }
    }

    /// Send no further close frame and drop what is not sealed yet; then only the frame
    /// already sealed, the lower layer's records and the transport's end go out.
    pub(crate) fn abandon(&mut self) {
        self.out = Out::Idle;
        self.pong = None;
        self.local = Local::Abandoned;
    }

    /// The connection failed (the first failure is kept): abandon, then the drain runs.
    pub(crate) fn fail(&mut self, f: Failure) {
        self.failed.get_or_insert(f);
        self.abandon();
    }

    /// The socket died (a send wait reported it): nothing more is sent, what is owed is
    /// dropped. The connection's outcome waits for the input's end ([`reset`](Self::reset)):
    /// the frames received before it may hold the peer's close.
    pub(crate) fn stop(&mut self) {
        self.unsent = None;
        self.abandon();
        self.end = End::Dead;
    }

    /// The socket is dead and the input ended, after every frame before it: the death is the
    /// connection's failure unless the peer's close came first (receiving was over, and what
    /// we still owed it is moot: a clean end). A failure stored before stays.
    pub(crate) fn reset(&mut self) {
        if self.peer == Peer::Open {
            self.failed.get_or_insert(Failure::Dead);
        }
        self.stop();
    }

    /// The lower layer refused to seal: nothing more can be sent, and the connection failed.
    fn broken(&mut self) {
        self.failed.get_or_insert(Failure::Dead);
        self.stop();
    }

    /// Whether this call can still send: the first failure, else the socket's death.
    fn alive(&self) -> Result<(), TxError> {
        self.result()?;
        if self.end == End::Dead {
            return Err(TxError::Failed(Failure::Dead));
        }
        Ok(())
    }

    fn refuse(&self) -> Result<(), TxError> {
        self.alive()?;
        if self.local != Local::Open {
            return Err(TxError::Closed);
        }
        Ok(())
    }

    fn check_send_validated(&self, len: usize) -> Result<(), TxError> {
        self.refuse()?;
        if len > self.max_send {
            return Err(TxError::TooBig { max_send: self.max_send });
        }
        Ok(())
    }

    /// `send`'s checks, before anything changes.
    pub(crate) fn check_send(&self, kind: Kind, payload: &[u8]) -> Result<(), TxError> {
        self.check_send_validated(payload.len())?;
        if kind == Kind::Text && core::str::from_utf8(payload).is_err() {
            return Err(TxError::InvalidText);
        }
        Ok(())
    }

    /// Whether a message of `len` bytes fits one frame.
    pub(crate) fn small(&self, len: usize) -> bool {
        len <= frame_cap(self.room(), self.masked())
    }

    /// Accepts a message that fits one frame, into `f`: sealed and sent now (kept in `unsent`
    /// if TCP has no room for it).
    pub(crate) fn accept_small(&mut self, kind: Kind, payload: &[u8], f: L::Frame) {
        debug_assert!(self.next_job() == Job::Idle && self.small(payload.len()));
        let op = if kind == Kind::Text { TEXT } else { BINARY };
        self.frame(f, FIN | op, payload);
    }

    /// Accepts a message longer than one frame: copied, then sent a fragment per frame.
    pub(crate) fn accept_large(&mut self, kind: Kind, payload: &[u8]) {
        debug_assert!(self.next_job() == Job::Idle && !self.small(payload.len()));
        self.buf.clear();
        grow(&mut self.buf, payload.len(), self.max_send);
        self.buf.extend_from_slice(payload);
        self.out = Out::Large { kind, offset: 0 };
    }

    /// The accepted message is out: all of it sealed and taken by TCP.
    pub(crate) fn sent(&self) -> bool {
        self.out == Out::Idle && self.unsent.is_none()
    }

    /// Queues our close (`code`, `reason`); a second call while ours is queued or out does
    /// nothing.
    pub(crate) fn queue_close(&mut self, code: u16, reason: &str) -> Result<(), TxError> {
        self.alive()?;
        if !close_sendable(code, reason) {
            return Err(TxError::InvalidClose);
        }
        match self.local {
            Local::Open => {
                let mut p = [0; 125];
                p[..2].copy_from_slice(&code.to_be_bytes());
                p[2..2 + reason.len()].copy_from_slice(reason.as_bytes());
                self.local = Local::Queued(Control::new(&p[..2 + reason.len()]));
                Ok(())
            }
            Local::Abandoned => Err(TxError::Closed),
            Local::Queued(_) | Local::Sent => Ok(()),
        }
    }

    /// Our close is sealed and taken by TCP.
    pub(crate) fn close_sent(&self) -> bool {
        self.local == Local::Sent && self.unsent.is_none()
    }

    /// The connection's outcome so far: the first failure, if any.
    pub(crate) fn result(&self) -> Result<(), TxError> {
        match &self.failed {
            Some(f) => Err(TxError::Failed(f.clone())),
            None => Ok(()),
        }
    }

    /// All the state a refused call must leave as it was.
    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> Snapshot {
        Snapshot {
            job: self.next_job(),
            unsent: self.unsent.as_ref().map(|(_, len)| *len),
            out: self.out,
            buf: self.buf.clone(),
            pong: self.pong,
            local: self.local,
            peer: self.peer,
            end: self.end,
            failed: self.failed.clone(),
        }
    }

    /// The state invariants; the sequence walk checks them after every event.
    #[cfg(test)]
    pub(crate) fn check_invariants(&self) {
        let job = self.next_job();
        // A refused frame goes out before anything else.
        if self.unsent.is_some() {
            assert!(matches!(job, Job::Resend(_)), "unsent but {job:?}");
        }
        if let Out::Large { offset, .. } = self.out {
            assert!(offset < self.buf.len(), "offset {offset} of {}", self.buf.len());
        }
        assert!(self.buf.capacity() <= self.max_send, "buffer {} over {}", self.buf.capacity(), self.max_send);
        if self.peer == Peer::Closed {
            assert_ne!(self.local, Local::Open, "the peer's close neither echoed nor answered");
        }
        // Open: nothing ended, so `send`'s first drive never reaches a Close or the end.
        if self.local == Local::Open {
            assert_eq!((self.end, &self.failed), (End::Open, &None));
            assert!(
                matches!(job, Job::Idle | Job::Resend(_) | Job::Frame(_, Work::Pending | Work::Pong | Work::Fragment)),
                "open but {job:?}"
            );
        }
        if self.failed.is_some() {
            assert_eq!(self.local, Local::Abandoned);
        }
        if self.local == Local::Abandoned {
            assert_eq!((self.out, &self.pong), (Out::Idle, &None));
        }
        match self.end {
            End::Open => {}
            End::Notify | End::Fin | End::Delivered => {
                let closed = self.local == Local::Sent && self.peer == Peer::Closed && self.out == Out::Idle;
                assert!(closed && self.pong.is_none() || self.local == Local::Abandoned, "ended at {:?} with {:?}", self.end, (self.local, self.peer, self.out, self.pong.is_some()));
                if self.end != End::Notify {
                    assert!(self.unsent.is_none(), "{:?} with a frame unsent", self.end);
                }
            }
            End::Dead => {
                assert!(self.unsent.is_none() && job == Job::Idle);
            }
        }
    }
}

// The shell: each method awaits the lower layer and calls the core; none changes state itself.
impl<L: PlainTx> TxCore<L> {
    /// One job of `next_job`; `false` when there is none. A wait that reports the socket's
    /// death stops sending ([`stop`](Self::stop)); the outcome waits for the input.
    pub(crate) async fn try_step(&mut self) -> bool {
        match self.next_job() {
            Job::Idle => return false,
            Job::Resend(len) => match self.lower.room(len).await {
                Ok(()) => self.resend(),
                Err(_) => self.stop(),
            },
            Job::Frame(len, work) => match self.frame_after_room(len).await {
                Some(f) => self.emit(f, len, work),
                None => self.stop(),
            },
            Job::Fin => self.fin(),
            Job::Delivered => {
                self.lower.delivered().await;
                self.delivered();
            }
        }
        true
    }

    /// Room for `len` bytes, then a frame; `None` if the socket died.
    async fn frame_after_room(&mut self, len: usize) -> Option<L::Frame> {
        self.lower.room(len).await.ok()?;
        self.lower.alloc().await.ok()
    }

    /// Steps while `more` holds and there is work.
    pub(crate) async fn drive(&mut self, more: impl Fn(&Self) -> bool) {
        while more(self) && self.try_step().await {}
    }

    /// Sends `payload` as one message: first what earlier calls left (their message's rest
    /// included), then this one, accepted whole, then out. Dropped before acceptance, nothing
    /// of it was sent; after, the rest goes out with the next call.
    pub(crate) async fn send(&mut self, kind: Kind, payload: &[u8]) -> Result<(), TxError> {
        self.check_send(kind, payload)?;
        self.send_checked(kind, payload).await
    }

    /// Sends a UTF-8 text message without re-validating `text`.
    pub(crate) async fn send_text(&mut self, text: &str) -> Result<(), TxError> {
        self.send_validated(Kind::Text, text.as_bytes()).await
    }

    /// Sends a binary message without text validation.
    pub(crate) async fn send_binary(&mut self, data: &[u8]) -> Result<(), TxError> {
        self.send_validated(Kind::Binary, data).await
    }

    /// Sends `payload` whose kind/UTF-8 invariant is already established by the caller.
    async fn send_validated(&mut self, kind: Kind, payload: &[u8]) -> Result<(), TxError> {
        self.check_send_validated(payload.len())?;
        self.send_checked(kind, payload).await
    }

    async fn send_checked(&mut self, kind: Kind, payload: &[u8]) -> Result<(), TxError> {
        self.drive(|c| c.next_job() != Job::Idle).await;
        // The drain changes only whether we can send (Local stays Open while we can).
        self.alive()?;
        if self.small(payload.len()) {
            // No room wait: a frame TCP refuses waits for room in `unsent`.
            match self.lower.alloc().await {
                Ok(f) => self.accept_small(kind, payload, f),
                Err(_) => self.stop(),
            }
        } else {
            self.accept_large(kind, payload);
        }
        self.drive(|c| !c.sent()).await;
        self.alive()
    }

    /// Queues our close and sends it once the message in progress is out.
    pub(crate) async fn close(&mut self, code: u16, reason: &str) -> Result<(), TxError> {
        self.queue_close(code, reason)?;
        self.drive(|c| !c.close_sent()).await;
        self.alive()
    }

    /// The service `recv` gives the jobs once it has a message: each job in order is polled
    /// once, stopping at the first that is not ready or after one fragment of a large
    /// message. Never waits.
    pub(crate) async fn service(&mut self) {
        loop {
            let job = self.next_job();
            if job == Job::Idle {
                return;
            }
            let mut step = pin!(self.try_step());
            let done = poll_fn(|cx| Poll::Ready(step.as_mut().poll(cx).is_ready())).await;
            if !done || matches!(job, Job::Frame(_, Work::Fragment)) {
                return;
            }
        }
    }

    /// Synchronous, non-blocking single step of `next_job`; returns `true` if a job completed
    /// or `false` if idle or a lower-layer check returned `Pending`. Never parks or allocates.
    pub(crate) fn try_step_sync(&mut self) -> bool {
        match self.next_job() {
            Job::Idle => return false,
            Job::Resend(len) => match self.lower.try_room(len) {
                Poll::Ready(Ok(())) => self.resend(),
                Poll::Ready(Err(_)) => self.stop(),
                Poll::Pending => return false,
            },
            Job::Frame(len, work) => match self.lower.try_room(len) {
                Poll::Ready(Ok(())) => match self.lower.try_alloc() {
                    Poll::Ready(Ok(f)) => self.emit(f, len, work),
                    Poll::Ready(Err(_)) => self.stop(),
                    Poll::Pending => return false,
                },
                Poll::Ready(Err(_)) => self.stop(),
                Poll::Pending => return false,
            },
            Job::Fin => self.fin(),
            Job::Delivered => match self.lower.try_delivered() {
                Poll::Ready(()) => self.delivered(),
                Poll::Pending => return false,
            },
        }
        true
    }

    /// Synchronous non-blocking counterpart to [`service`](Self::service): flushes every ready
    /// send job (refused frame, TLS pending alert/KeyUpdate, pong, close echo, close_notify, FIN)
    /// without waiting, stopping at the first pending job or after one large-message fragment.
    pub(crate) fn service_sync(&mut self) {
        loop {
            let job = self.next_job();
            if job == Job::Idle {
                return;
            }
            if !self.try_step_sync() || matches!(job, Job::Frame(_, Work::Fragment)) {
                return;
            }
        }
    }

    /// Everything left, through the transport's end, as far as it goes without the peer.
    #[cfg(test)]
    pub(crate) async fn finish(&mut self) {
        self.drive(|_| true).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every frame room a core takes (from the largest control frame to 70000 B), both roles:
    /// `frame_cap` is the largest payload whose minimally encoded frame fits the room.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn frame_cap_is_the_largest_payload_that_fits() {
        for role in [Role::Server, Role::Client] {
            let masked = role == Role::Client;
            for room in max_control_frame(role)..=70_000 {
                let cap = frame_cap(room, masked);
                assert!(header_len(cap, masked) + cap <= room, "{role:?} room {room} cap {cap}");
                assert!(header_len(cap + 1, masked) + cap + 1 > room, "{role:?} room {room}: {cap} is not the most");
            }
        }
    }

    /// `write_frame` stays inside a buffer of exactly the frame's length: each length class's
    /// edges, and the cap of the rooms around each class edge.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn write_frame_fills_exactly_the_frame() {
        let rooms = (127..=140).chain(65_530..=65_550);
        for masked in [false, true] {
            let mask = masked.then_some([1, 2, 3, 4]);
            let caps = rooms.clone().filter(|&r| r >= max_control_frame(Role::Client) || !masked).map(|r| frame_cap(r, masked));
            for len in [0, 1, 124, 125, 126, 127, 0xffff, 0x1_0000].into_iter().chain(caps) {
                let payload = vec![0x5a; len];
                let mut frame = vec![0; header_len(len, masked) + len];
                write_frame(&mut frame, FIN | BINARY, &payload, mask);
                let body = &frame[header_len(len, masked)..];
                let unmasked: Vec<u8> = body.iter().enumerate().map(|(i, b)| b ^ mask.map_or(0, |k| k[i & 3])).collect();
                assert_eq!(unmasked, payload, "masked {masked} len {len}");
            }
        }
    }
}
