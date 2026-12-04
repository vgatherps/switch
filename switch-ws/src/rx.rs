//! Receive core: parses WebSocket frames (RFC 6455) out of the lower layer's
//! runs and hands out messages that borrow the received bytes in place.

use switch_frame::ImmutableFrame;
use switch_tls::ChunkSlice;

use crate::lower::PlainRx;
use crate::mask::apply as unmask;
use crate::utf8::Utf8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// Receives unmasked WebSocket frames.
    Client,
    /// Receives masked WebSocket frames.
    Server,
}

/// A connection's message size limits, given to `connect`, `connect_ws` or `accept_ws`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// Largest received message, counting the data of all its WebSocket frames; control
    /// WebSocket frames have a separate 125 B limit. A WebSocket frame header announcing a
    /// length that takes the message past it fails with [`ProtocolError::MessageTooBig`]
    /// before any of that WebSocket frame's data is read. The message buffer grows only as
    /// its bytes arrive.
    pub max_message: usize,
    /// Largest message `send` accepts; a larger one is refused with `TooBig` and nothing is
    /// sent.
    pub max_send: usize,
}

impl Default for Limits {
    /// 64 MiB each way, tungstenite's message limit.
    fn default() -> Limits {
        Limits { max_message: 64 << 20, max_send: 64 << 20 }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub role: Role,
    pub limits: Limits,
}

impl Config {
    pub fn new(role: Role, limits: Limits) -> Config {
        Config { role, limits }
    }
}

/// A data message's type. Text must be UTF-8: received text is checked as it arrives, and
/// `send` refuses text that is not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Text,
    Binary,
}

/// How the peer broke the WebSocket protocol, inside `Failure::Protocol`.
///
/// No WebSocket close frame is sent: the connection sends close_notify (over TLS) and FIN,
/// then reports the failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProtocolError {
    /// A WebSocket frame with a reserved bit (RSV1 to RSV3) set; no extension is negotiated that would
    /// define one.
    ReservedBits,
    /// A WebSocket frame with an opcode RFC 6455 does not define; the opcode.
    UnknownOpcode(u8),
    /// A ping, pong or close WebSocket frame without FIN.
    FragmentedControl,
    /// A ping, pong or close WebSocket frame with more than 125 B of payload.
    ControlTooBig,
    /// A continuation WebSocket frame with no message in progress.
    UnexpectedContinuation,
    /// A new data WebSocket frame while a fragmented message is in progress.
    ExpectedContinuation,
    /// Server role: a WebSocket frame without mask.
    UnmaskedFrame,
    /// Client role: a masked WebSocket frame.
    MaskedFrame,
    /// The 64-bit length has its top bit set.
    LengthTopBit,
    /// A 16-bit length below 126 or a 64-bit length below 65536 (RFC 6455 §5.2).
    NonMinimalLength,
    /// A close payload of 1 byte.
    InvalidCloseLength,
    /// A Text message, or a WebSocket close frame's reason, that is not UTF-8.
    InvalidUtf8,
    /// A data WebSocket frame that takes its message past [`Limits::max_message`].
    MessageTooBig,
}

#[derive(Debug, PartialEq, Eq)]
pub enum WsError<E> {
    Protocol(ProtocolError),
    /// The peer sent a valid WebSocket close frame; see [`WsRx::peer_close`].
    Closed,
    Lower(E),
}

/// A connection failure; once set every later `recv` returns it again.
#[derive(Clone, Copy, Debug)]
enum Stop {
    Protocol(ProtocolError),
    Closed,
}

impl From<ProtocolError> for Stop {
    fn from(e: ProtocolError) -> Stop {
        Stop::Protocol(e)
    }
}

impl<E> From<Stop> for WsError<E> {
    fn from(s: Stop) -> WsError<E> {
        match s {
            Stop::Protocol(e) => WsError::Protocol(e),
            Stop::Closed => WsError::Closed,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Op {
    Cont,
    Text,
    Binary,
    Close,
    Ping,
    Pong,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Body {
    /// First frame of an unfragmented-so-far message: direct or scratch is
    /// decided once its payload starts arriving.
    Undecided,
    Scratch,
    Control,
}

#[derive(Clone, Copy)]
struct Frame {
    op: Op,
    fin: bool,
    mask: Option<[u8; 4]>,
    phase: usize,
    left: usize,
    body: Body,
}

#[derive(Clone, Copy)]
struct Msg {
    kind: Kind,
    stamp: u64,
}

/// Where a delivered message lives, without borrowing it.
#[derive(Clone, Copy)]
struct Located {
    /// In the lower layer's current run; otherwise in scratch.
    direct: bool,
    len: usize,
    kind: Kind,
    stamp: u64,
}

/// A control frame payload (at most 125 B, RFC 6455 §5.5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Control {
    buf: [u8; 125],
    len: usize,
}

impl Control {
    pub(crate) const EMPTY: Control = Control { buf: [0; 125], len: 0 };

    /// Panics above 125 B.
    pub(crate) fn new(p: &[u8]) -> Control {
        let mut c = Control::EMPTY;
        c.buf[..p.len()].copy_from_slice(p);
        c.len = p.len();
        c
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

struct Header {
    /// The length used the shortest encoding.
    minimal: bool,
    fin: bool,
    rsv: u8,
    opcode: u8,
    mask: Option<[u8; 4]>,
    len: u64,
}

fn header_len(b1: u8) -> usize {
    let ext = match b1 & 0x7f {
        126 => 2,
        127 => 8,
        _ => 0,
    };
    2 + ext + if b1 & 0x80 != 0 { 4 } else { 0 }
}

/// `h` is exactly `header_len(h[1])` bytes.
fn parse_header(h: &[u8]) -> Header {
    let (len, rest) = match h[1] & 0x7f {
        126 => (u16::from_be_bytes([h[2], h[3]]) as u64, &h[4..]),
        127 => (u64::from_be_bytes(h[2..10].try_into().unwrap()), &h[10..]),
        n => (n as u64, &h[2..]),
    };
    let minimal = match h[1] & 0x7f {
        126 => len >= 126,
        127 => len >= 1 << 16,
        _ => true,
    };
    Header {
        minimal,
        fin: h[0] & 0x80 != 0,
        rsv: h[0] & 0x70,
        opcode: h[0] & 0x0f,
        mask: (h[1] & 0x80 != 0).then(|| rest[..4].try_into().unwrap()),
        len,
    }
}

/// RFC 6455 §7.4 plus the IANA registry (1014 Bad Gateway).
fn close_code_allowed(c: u16) -> bool {
    matches!(c, 1000..=1003 | 1007..=1014 | 3000..=4999)
}

/// Whether we may send a close with `code` and `reason`: a code a peer may send, and a
/// payload (2 B code + reason) within a control frame's 125 B.
pub(crate) fn close_sendable(code: u16, reason: &str) -> bool {
    close_code_allowed(code) && reason.len() <= 123
}

/// Make room for `additional` more bytes: at least doubling, never past `max`.
/// The caller has checked `len + additional <= max`.
pub(crate) fn grow(v: &mut Vec<u8>, additional: usize, max: usize) {
    let need = v.len() + additional;
    if need > v.capacity() {
        let target = need.max(2 * v.capacity()).min(max);
        v.reserve_exact(target - v.len());
    }
}

struct Core {
    role: Role,
    max_message: usize,
    stop: Option<Stop>,
    hdr: [u8; 14],
    hdr_len: usize,
    /// Stamp of the run holding the current header's first byte.
    hdr_stamp: u64,
    frame: Option<Frame>,
    ctrl: Control,
    /// Message being assembled in scratch.
    msg: Option<Msg>,
    utf8: Utf8,
    scratch: Vec<u8>,
    /// The newest ping's payload; owed as a pong while `pong_due`.
    pong: Control,
    pong_due: bool,
    close: Option<Control>,
}

impl Core {
    /// Header bytes from `b`: bytes used, and the header once complete.
    /// Parsed from `b` directly when whole, else gathered in `hdr`.
    fn gather(&mut self, b: &[u8], stamp: u64) -> (usize, Option<Header>) {
        if self.hdr_len == 0 {
            self.hdr_stamp = stamp;
            if b.len() >= 2 {
                let n = header_len(b[1]);
                if b.len() >= n {
                    return (n, Some(parse_header(&b[..n])));
                }
            }
        }
        let mut used = 0;
        loop {
            let need = if self.hdr_len < 2 { 2 } else { header_len(self.hdr[1]) };
            if self.hdr_len == need {
                self.hdr_len = 0;
                return (used, Some(parse_header(&self.hdr[..need])));
            }
            if used == b.len() {
                return (used, None);
            }
            let k = (need - self.hdr_len).min(b.len() - used);
            self.hdr[self.hdr_len..self.hdr_len + k].copy_from_slice(&b[used..used + k]);
            self.hdr_len += k;
            used += k;
        }
    }

    /// Checks in tungstenite's order, so both report the same failure class.
    fn validate(&mut self, h: Header) -> Result<Frame, ProtocolError> {
        let op = match h.opcode {
            0 => Op::Cont,
            1 => Op::Text,
            2 => Op::Binary,
            8 => Op::Close,
            9 => Op::Ping,
            10 => Op::Pong,
            o => return Err(ProtocolError::UnknownOpcode(o)),
        };
        if h.len >> 63 != 0 {
            return Err(ProtocolError::LengthTopBit);
        }
        if !h.minimal {
            return Err(ProtocolError::NonMinimalLength);
        }
        // a data frame passing the message limit; control frames have their own 125 B limit
        let data = matches!(op, Op::Cont | Op::Text | Op::Binary);
        if data && h.len > self.max_message as u64 {
            return Err(ProtocolError::MessageTooBig);
        }
        let len = h.len as usize;
        if self.role == Role::Server && h.mask.is_none() {
            return Err(ProtocolError::UnmaskedFrame);
        }
        if h.rsv != 0 {
            return Err(ProtocolError::ReservedBits);
        }
        if self.role == Role::Client && h.mask.is_some() {
            return Err(ProtocolError::MaskedFrame);
        }
        let body = match op {
            Op::Close | Op::Ping | Op::Pong => {
                if !h.fin {
                    return Err(ProtocolError::FragmentedControl);
                }
                if h.len > 125 {
                    return Err(ProtocolError::ControlTooBig);
                }
                self.ctrl.len = 0;
                Body::Control
            }
            Op::Cont => {
                if self.msg.is_none() {
                    return Err(ProtocolError::UnexpectedContinuation);
                }
                if len > self.max_message - self.scratch.len() {
                    return Err(ProtocolError::MessageTooBig);
                }
                Body::Scratch
            }
            Op::Text | Op::Binary => {
                if self.msg.is_some() {
                    return Err(ProtocolError::ExpectedContinuation);
                }
                Body::Undecided
            }
        };
        Ok(Frame { op, fin: h.fin, mask: h.mask, phase: 0, left: len, body })
    }

    fn control(&mut self, op: Op) -> Result<(), Stop> {
        match op {
            Op::Ping => {
                self.pong = self.ctrl;
                self.pong_due = true;
            }
            Op::Close => {
                let p = self.ctrl.bytes();
                if p.len() == 1 {
                    return Err(ProtocolError::InvalidCloseLength.into());
                }
                if p.len() >= 2 {
                    let code = u16::from_be_bytes([p[0], p[1]]);
                    if !close_code_allowed(code) {
                        // RFC 6455 §7.4.1: the close handshake still completes, with 1002
                        self.close = Some(Control::new(&1002u16.to_be_bytes()));
                        return Err(Stop::Closed);
                    }
                    if core::str::from_utf8(&p[2..]).is_err() {
                        return Err(ProtocolError::InvalidUtf8.into());
                    }
                }
                self.close = Some(self.ctrl);
                return Err(Stop::Closed);
            }
            _ => {}
        }
        Ok(())
    }

    /// Parse `buf` (one run, first byte stamped `stamp`) until a message is
    /// complete or the run ends. Returns the bytes used: on a direct message
    /// this stops before its payload, which stays in the run.
    fn step(&mut self, mut buf: ChunkSlice<'_>, stamp: u64) -> Result<(usize, Option<Located>), Stop> {
        let mut pos = 0;
        let total = buf.as_slice().len();
        loop {
            let mut f = match self.frame {
                Some(f) => f,
                None => {
                    if pos == total {
                        return Ok((pos, None));
                    }
                    let (used, h) = self.gather(&buf.as_slice()[pos..], stamp);
                    pos += used;
                    match h {
                        Some(h) => self.validate(h)?,
                        None => return Ok((pos, None)),
                    }
                }
            };
            let avail = total - pos;
            match f.body {
                Body::Control => {
                    let n = f.left.min(avail);
                    let dst = &mut self.ctrl.buf[self.ctrl.len..self.ctrl.len + n];
                    dst.copy_from_slice(&buf.as_slice()[pos..pos + n]);
                    unmask(dst, f.mask, &mut f.phase);
                    self.ctrl.len += n;
                    pos += n;
                    f.left -= n;
                    if f.left > 0 {
                        self.frame = Some(f);
                        return Ok((pos, None));
                    }
                    self.frame = None;
                    self.control(f.op)?;
                }
                Body::Undecided => {
                    let kind = if f.op == Op::Text { Kind::Text } else { Kind::Binary };
                    if f.fin && f.left <= avail {
                        if f.mask.is_some() {
                            let ChunkSlice::Mut(ref mut slice) = buf else {
                                unreachable!("masked frame in frozen read-only buffer");
                            };
                            unmask(&mut slice[pos..pos + f.left], f.mask, &mut f.phase);
                        }
                        let payload = &buf.as_slice()[pos..pos + f.left];
                        if kind == Kind::Text && core::str::from_utf8(payload).is_err() {
                            return Err(ProtocolError::InvalidUtf8.into());
                        }
                        self.frame = None;
                        let at = Located { direct: true, len: f.left, kind, stamp: self.hdr_stamp };
                        return Ok((pos, Some(at)));
                    }
                    if avail == 0 {
                        self.frame = Some(f);
                        return Ok((pos, None));
                    }
                    self.scratch.clear();
                    self.msg = Some(Msg { kind, stamp: self.hdr_stamp });
                    f.body = Body::Scratch;
                    self.frame = Some(f);
                }
                Body::Scratch => {
                    let n = f.left.min(avail);
                    // grown by the bytes received, not the length a header claims (the header
                    // checks kept the message within `max_message`)
                    grow(&mut self.scratch, n, self.max_message);
                    let start = self.scratch.len();
                    self.scratch.extend_from_slice(&buf.as_slice()[pos..pos + n]);
                    let piece = &mut self.scratch[start..start + n];
                    unmask(piece, f.mask, &mut f.phase);
                    let msg = self.msg.expect("scratch frame without message");
                    if msg.kind == Kind::Text && self.utf8.feed(piece).is_err() {
                        return Err(ProtocolError::InvalidUtf8.into());
                    }
                    pos += n;
                    f.left -= n;
                    if f.left > 0 {
                        self.frame = Some(f);
                        return Ok((pos, None));
                    }
                    self.frame = None;
                    if f.fin {
                        self.msg = None;
                        if msg.kind == Kind::Text && self.utf8.finish().is_err() {
                            return Err(ProtocolError::InvalidUtf8.into());
                        }
                        let at = Located {
                            direct: false,
                            len: self.scratch.len(),
                            kind: msg.kind,
                            stamp: msg.stamp,
                        };
                        return Ok((pos, Some(at)));
                    }
                }
            }
        }
    }
}

/// Receive half of a connection over lower layer `R`.
pub struct WsRx<R: PlainRx> {
    lower: R,
    core: Core,
    /// Payload of the last direct message, consumed at the next `recv`.
    pending: usize,
    /// A complete message found by `has_message`, returned by the next `take_message`.
    ready: Option<Located>,
}

impl<R: PlainRx> WsRx<R> {
    pub fn new(lower: R, config: Config) -> WsRx<R> {
        WsRx {
            lower,
            core: Core {
                role: config.role,
                max_message: config.limits.max_message,
                stop: None,
                hdr: [0; 14],
                hdr_len: 0,
                hdr_stamp: 0,
                frame: None,
                ctrl: Control::EMPTY,
                msg: None,
                utf8: Utf8::default(),
                // allocated on the first message spanning runs, then kept
                scratch: Vec::new(),
                pong: Control::EMPTY,
                pong_due: false,
                close: None,
            },
            pending: 0,
            ready: None,
        }
    }

    /// Hand the next frame to the lower layer. Call after `has_message` returned `false`.
    pub fn push(&mut self, f: R::Frame) {
        self.lower.push(f)
    }

    /// The next complete message, or `None` when a `push` is needed. Control
    /// frames are handled here: a ping's payload is owed as a pong ([`take_pong`](Self::take_pong)),
    /// a valid close ends the connection with [`WsError::Closed`].
    ///
    /// The message borrows `self`, so no further `recv` runs while it is held. (The async
    /// receive loop uses `has_message` and `take_message`, which a loop can hold across awaits.)
    #[cfg(test)]
    pub fn recv(&mut self, tx: &mut R::Tx) -> Result<Option<Message<'_>>, WsError<R::Error>> {
        self.has_message(tx)?;
        Ok(self.take_message())
    }

    #[cfg(test)]
    pub fn recv_owned(&mut self, tx: &mut R::Tx) -> Result<Option<OwnedMessage>, WsError<R::Error>> {
        self.has_message(tx)?;
        Ok(self.take_owned_message())
    }

    /// The message the last `has_message` found, once; `None` if it found none. Parses
    /// nothing.
    pub(crate) fn take_message(&mut self) -> Option<Message<'_>> {
        let at = self.ready.take()?;
        Some(Message {
            kind: at.kind,
            bytes: if at.direct { &self.lower.current()[..at.len] } else { &self.core.scratch[..at.len] },
            rx_timestamp: at.stamp,
        })
    }

    /// The message the last `has_message` found as an owned (`'static`) [`OwnedMessage`], once.
    /// Returns [`Payload::Frame`] zero-copy when the payload sits directly in an
    /// `OwnedFrame`-backed RX buffer and slicing does not alias trailing undecrypted/masked
    /// bytes; falls back to [`Payload::Bytes`] otherwise.
    pub(crate) fn take_owned_message(&mut self) -> Option<OwnedMessage> {
        let at = self.ready.take()?;
        let payload = if at.len == 0 {
            self.pending = 0;
            Payload::Bytes(Vec::new())
        } else if at.direct {
            let allow_freeze_tail = self.core.role == Role::Client;
            self.pending = 0;
            if let Some(frame) = self.lower.take_frame(at.len, allow_freeze_tail) {
                Payload::Frame(frame)
            } else {
                let bytes = self.lower.current()[..at.len].to_vec();
                self.lower.consume(at.len);
                Payload::Bytes(bytes)
            }
        } else {
            Payload::Bytes(self.core.scratch[..at.len].to_vec())
        };
        Some(OwnedMessage {
            kind: at.kind,
            payload,
            rx_timestamp: at.stamp,
        })
    }

    /// Parse until a message is complete: `Ok(true)` and `take_message` returns it, or
    /// `Ok(false)` when a frame must be pushed. An async receive loop awaits frames on
    /// `false`; it cannot keep a message across such a loop.
    pub fn has_message(&mut self, tx: &mut R::Tx) -> Result<bool, WsError<R::Error>> {
        if self.ready.is_none() {
            self.ready = self.next(tx)?;
        }
        Ok(self.ready.is_some())
    }

    /// The pong owed for the newest ping, once: a later call returns `None`
    /// until another ping arrives.
    pub fn take_pong(&mut self) -> Option<&[u8]> {
        let due = core::mem::take(&mut self.core.pong_due);
        due.then(|| self.core.pong.bytes())
    }

    /// The close payload to echo once `recv` returned `Closed`: the peer's, validated, or
    /// 1002 (protocol error) when its status code is not one a peer may send.
    pub fn peer_close(&self) -> Option<&[u8]> {
        self.core.close.as_ref().map(Control::bytes)
    }

    /// Stops receiving: drops what the lower layer holds and any found message. Nothing is
    /// pushed or parsed after.
    pub(crate) fn discard(&mut self) {
        self.lower.discard();
        self.pending = 0;
        self.ready = None;
    }

    /// The lower layer ended its stream (TLS close_notify) and `has_message` found no message.
    pub(crate) fn eof(&self) -> bool {
        self.lower.eof()
    }

    /// TCP FIN while reading; see [`PlainRx::fin`].
    pub(crate) fn fin(&mut self, tx: &mut R::Tx) -> Result<(), R::Error> {
        self.lower.fin(tx)
    }

    fn next(&mut self, tx: &mut R::Tx) -> Result<Option<Located>, WsError<R::Error>> {
        if let Some(s) = self.core.stop {
            return Err(s.into());
        }
        if self.pending > 0 {
            self.lower.consume(self.pending);
            self.pending = 0;
        }
        loop {
            let Some(c) = self.lower.chunk(tx).map_err(WsError::Lower)? else {
                return Ok(None);
            };
            match self.core.step(c.bytes, c.rx_timestamp) {
                Err(s) => {
                    self.core.stop = Some(s);
                    return Err(s.into());
                }
                Ok((used, at)) => {
                    self.lower.consume(used);
                    if let Some(at) = at {
                        if at.direct {
                            self.pending = at.len;
                        }
                        return Ok(Some(at));
                    }
                }
            }
        }
    }
}

/// A received Text or Binary message. Ping, pong and close WebSocket frames are handled inside
/// `recv` and never returned.
///
/// It borrows the connection, so the next `recv` cannot run while it is held: copy what must
/// outlive it. A message that arrived inside one frame (over TLS, one record) is that frame's
/// own bytes; one that spans frames, records or WebSocket fragments is a copy in a buffer the
/// connection keeps.
pub struct Message<'r> {
    kind: Kind,
    bytes: &'r [u8],
    rx_timestamp: u64,
}

impl Message<'_> {
    pub fn kind(&self) -> Kind {
        self.kind
    }

    /// The payload.
    pub fn bytes(&self) -> &[u8] {
        self.bytes
    }

    /// The payload as text for a Text message, `None` for Binary. The UTF-8 was checked on
    /// receipt, so this does not check it again.
    pub fn text(&self) -> Option<&str> {
        match self.kind {
            Kind::Text => {
                debug_assert!(core::str::from_utf8(self.bytes).is_ok(), "validated text changed");
                // SAFETY: a Text message's bytes were validated as UTF-8 on receipt
                // (`Core::step`: `from_utf8` over a direct payload, `Utf8::feed` and `finish`
                // over scratch), and these are those bytes: scratch is written only by a later
                // `recv`, which this message's borrow of the receive half rules out, and a
                // direct payload is read through `PlainRx::current`, which returns exactly the
                // bytes it handed out, unchanged, until the next `chunk` or `push` (the same
                // borrow rules those out; `TlsRx::current` documents it for switch-tls).
                Some(unsafe { core::str::from_utf8_unchecked(self.bytes) })
            }
            Kind::Binary => None,
        }
    }

    /// The NIC receive stamp of the frame where the message began (over TLS, where the record
    /// holding its first byte began); 0 if the NIC gave none.
    pub fn rx_timestamp(&self) -> u64 {
        self.rx_timestamp
    }
}

/// Owned payload of a received WebSocket message.
///
/// Single-frame messages backed by an RX buffer arrive as [`Payload::Frame`] with zero copies;
/// messages spanning TCP segments, TLS records, or WebSocket fragments arrive as [`Payload::Bytes`].
/// Holding a [`Payload::Frame`] keeps its underlying RX buffer (DPDK RX mbuf or Junction ring slot)
/// until dropped.
#[derive(Debug)]
pub enum Payload {
    Frame(ImmutableFrame),
    Bytes(Vec<u8>),
}

impl core::ops::Deref for Payload {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Self::Frame(f) => f,
            Self::Bytes(v) => v,
        }
    }
}

impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl Payload {
    /// Returns the underlying [`ImmutableFrame`] if this payload is zero-copy frame-backed.
    pub fn into_frame(self) -> Option<ImmutableFrame> {
        match self {
            Self::Frame(f) => Some(f),
            Self::Bytes(_) => None,
        }
    }

    /// Converts the payload into a `Vec<u8>`, copying only if it is [`Payload::Frame`].
    pub fn into_vec(self) -> Vec<u8> {
        match self {
            Self::Frame(f) => f.to_vec(),
            Self::Bytes(v) => v,
        }
    }
}

/// An owned (`'static`) received Text or Binary message.
///
/// Unlike [`Message`], holding an `OwnedMessage` does not borrow the connection, so it can be
/// kept across subsequent receives, cloned via [`ImmutableFrame`] for fan-out, or passed directly
/// to `send`. Single-frame messages backed by an RX frame are delivered zero-copy as
/// [`Payload::Frame`].
#[derive(Debug)]
pub struct OwnedMessage {
    kind: Kind,
    payload: Payload,
    rx_timestamp: u64,
}

impl OwnedMessage {
    pub fn kind(&self) -> Kind {
        self.kind
    }

    /// The payload bytes.
    pub fn bytes(&self) -> &[u8] {
        &self.payload
    }

    /// The payload as text for a Text message, `None` for Binary. The UTF-8 was checked on
    /// receipt, so this does not check it again.
    pub fn text(&self) -> Option<&str> {
        match self.kind {
            Kind::Text => {
                let bytes = self.bytes();
                debug_assert!(core::str::from_utf8(bytes).is_ok(), "validated text changed");
                // SAFETY: a Text message's bytes were validated as UTF-8 on receipt and `Payload`
                // owns immutable bytes (`ImmutableFrame` or owned `Vec<u8>`) that cannot be mutated.
                Some(unsafe { core::str::from_utf8_unchecked(bytes) })
            }
            Kind::Binary => None,
        }
    }

    /// The NIC receive stamp of the frame where the message began (over TLS, where the record
    /// holding its first byte began); 0 if the NIC gave none.
    pub fn rx_timestamp(&self) -> u64 {
        self.rx_timestamp
    }

    /// Borrows the underlying [`Payload`].
    pub fn payload(&self) -> &Payload {
        &self.payload
    }

    /// Consumes the message and returns its [`Payload`].
    pub fn into_payload(self) -> Payload {
        self.payload
    }

    /// Returns the underlying [`ImmutableFrame`] if this message is zero-copy frame-backed.
    pub fn into_frame(self) -> Option<ImmutableFrame> {
        self.payload.into_frame()
    }
}

#[cfg(test)]
mod tests {
    use core::cell::Cell;
    use core::ptr::{NonNull, addr_of_mut};
    use std::rc::Rc;

    use switch_frame::OwnedFrame;
    use switch_tls::RxFrame;

    use super::*;
    use crate::raw::Raw;

    struct F(Vec<u8>);

    impl RxFrame for F {
        fn payload(&self) -> &[u8] {
            &self.0
        }
        fn payload_mut(&mut self) -> &mut [u8] {
            &mut self.0
        }
        fn rx_timestamp(&self) -> u64 {
            0
        }
        fn advance(&mut self, cnt: usize) {
            self.0.drain(..cnt);
        }
    }

    struct StampedFrame {
        frame: OwnedFrame,
        stamp: u64,
    }

    impl RxFrame for StampedFrame {
        fn payload(&self) -> &[u8] {
            &self.frame
        }
        fn payload_mut(&mut self) -> &mut [u8] {
            &mut self.frame
        }
        fn rx_timestamp(&self) -> u64 {
            self.stamp
        }
        fn advance(&mut self, cnt: usize) {
            self.frame.advance(cnt);
        }
        fn into_frame(self) -> Result<OwnedFrame, Self> {
            Ok(self.frame)
        }
    }

    fn heap_frame(bytes: &[u8], stamp: u64, releases: &Rc<Cell<usize>>) -> StampedFrame {
        #[repr(C)]
        struct Buf {
            refs: u16,
            data: [u8; 512],
            releases: Rc<Cell<usize>>,
        }
        unsafe extern "C" fn release(rc: NonNull<u16>, _: *mut ()) {
            let b = unsafe { Box::from_raw(rc.as_ptr().cast::<Buf>()) };
            b.releases.set(b.releases.get() + 1);
        }

        assert!(bytes.len() <= 512);
        let mut buf = Box::new(Buf {
            refs: 1,
            data: [0; 512],
            releases: releases.clone(),
        });
        buf.data[..bytes.len()].copy_from_slice(bytes);
        let ptr = Box::into_raw(buf);
        let frame = unsafe {
            let rc = NonNull::new_unchecked(addr_of_mut!((*ptr).refs));
            let data_off = (core::mem::offset_of!(Buf, data) - core::mem::offset_of!(Buf, refs)) as u32;
            OwnedFrame::from_raw_parts(
                rc,
                data_off,
                u32::try_from(bytes.len()).unwrap(),
                release,
                core::ptr::null_mut(),
            )
        };
        StampedFrame { frame, stamp }
    }

    fn frame(b0: u8, payload: &[u8]) -> Vec<u8> {
        assert!(payload.len() < 126);
        [&[b0, payload.len() as u8][..], payload].concat()
    }

    fn masked_frame(b0: u8, key: [u8; 4], payload: &[u8]) -> Vec<u8> {
        assert!(payload.len() < 126);
        let mut out = vec![b0, 0x80 | payload.len() as u8];
        out.extend_from_slice(&key);
        let start = out.len();
        out.resize(start + payload.len(), 0);
        crate::mask::copy_masked(&mut out[start..], payload, key);
        out
    }

    /// `text()` gives back the validated payload without checking it again: a direct message
    /// (read through the lower layer) and one assembled in scratch, both with multibyte text.
    /// The check is `text()`'s debug_assert, which re-validates in every test build. `make miri`
    /// runs this under Miri too (`cargo +nightly miri test -p switch-ws --lib`).
    #[test]
    fn text_is_the_payload_validated_on_receipt() {
        let t = "a€𝄞b";
        let mut rx = WsRx::new(Raw::new(), Config::new(Role::Client, Limits::default()));
        rx.push(F(frame(0x81, t.as_bytes())));
        assert_eq!(rx.recv(&mut ()).unwrap().unwrap().text(), Some(t));
        assert!(rx.recv(&mut ()).unwrap().is_none());
        let wire = frame(0x81, t.as_bytes());
        rx.push(F(wire[..5].to_vec()));
        assert!(rx.recv(&mut ()).unwrap().is_none());
        rx.push(F(wire[5..].to_vec()));
        let m = rx.recv(&mut ()).unwrap().unwrap();
        assert_eq!(m.text(), Some(t));
        assert!(!m.bytes().is_empty());
        assert!(rx.recv(&mut ()).unwrap().is_none());
        rx.push(F(frame(0x82, &[0xff])));
        assert_eq!(rx.recv(&mut ()).unwrap().unwrap().text(), None);
    }

    /// 5 WS messages coalesced in a single client `OwnedFrame` all arrive as zero-copy
    /// `Payload::Frame` slices; the backing RX frame is released only after all 5 drop.
    #[test]
    fn ws_client_coalesced_segment_returns_zero_copy_frames() {
        let releases = Rc::new(Cell::new(0));
        let mut wire = Vec::new();
        let expected = ["one", "two€", "three", "four", "five𝄞"];
        for msg in expected {
            wire.extend_from_slice(&frame(0x81, msg.as_bytes()));
        }
        let mut rx = WsRx::new(Raw::new(), Config::new(Role::Client, Limits::default()));
        rx.push(heap_frame(&wire, 42, &releases));

        let mut owned = Vec::new();
        for want in expected {
            let m = rx.recv_owned(&mut ()).unwrap().expect("coalesced message");
            assert_eq!(m.kind(), Kind::Text);
            assert_eq!(m.text(), Some(want));
            assert_eq!(m.rx_timestamp(), 42);
            assert!(matches!(m.payload(), Payload::Frame(_)), "expected zero-copy frame for {want}");
            owned.push(m);
        }
        assert!(rx.recv_owned(&mut ()).unwrap().is_none());
        assert_eq!(releases.get(), 0, "backing frame must stay live while slices exist");

        for m in owned.drain(..4) {
            drop(m);
            assert_eq!(releases.get(), 0);
        }
        drop(owned);
        assert_eq!(releases.get(), 1, "backing frame releases once after final slice drops");
    }

    /// Server role receiving masked frames: a single masked message in one frame returns zero-copy
    /// `Payload::Frame`; two masked messages in one frame return `Payload::Bytes` for the first
    /// (keeping mutable ownership to unmask the second) and `Payload::Frame` for the final one.
    #[test]
    fn ws_server_masked_single_vs_coalesced() {
        let releases = Rc::new(Cell::new(0));
        let mut rx = WsRx::new(Raw::new(), Config::new(Role::Server, Limits::default()));

        // Single masked message -> zero-copy Frame.
        let one = masked_frame(0x82, [1, 2, 3, 4], b"solo");
        rx.push(heap_frame(&one, 7, &releases));
        let m = rx.recv_owned(&mut ()).unwrap().unwrap();
        assert_eq!(m.bytes(), b"solo");
        assert_eq!(m.rx_timestamp(), 7);
        assert!(matches!(m.payload(), Payload::Frame(_)));
        assert!(rx.recv_owned(&mut ()).unwrap().is_none());
        assert_eq!(releases.get(), 0);
        drop(m);
        assert_eq!(releases.get(), 1);

        // Two masked messages coalesced -> first Bytes, second Frame.
        let mut two = masked_frame(0x81, [5, 6, 7, 8], b"first");
        two.extend_from_slice(&masked_frame(0x81, [9, 10, 11, 12], b"second"));
        rx.push(heap_frame(&two, 8, &releases));
        let m1 = rx.recv_owned(&mut ()).unwrap().unwrap();
        assert_eq!(m1.text(), Some("first"));
        assert!(matches!(m1.payload(), Payload::Bytes(_)));
        let m2 = rx.recv_owned(&mut ()).unwrap().unwrap();
        assert_eq!(m2.text(), Some("second"));
        assert!(matches!(m2.payload(), Payload::Frame(_)));
        assert!(rx.recv_owned(&mut ()).unwrap().is_none());
        assert_eq!(releases.get(), 1);
        drop(m1);
        assert_eq!(releases.get(), 1);
        drop(m2);
        assert_eq!(releases.get(), 2);
    }

    /// `OwnedMessage` preserves validated UTF-8 `text()`, `Payload::into_frame()`, and
    /// `Payload::into_vec()` across both frame-backed and straddling scratch-backed messages.
    #[test]
    fn owned_message_text_and_payload_conversions() {
        let releases = Rc::new(Cell::new(0));
        let mut rx = WsRx::new(Raw::new(), Config::new(Role::Client, Limits::default()));

        let direct = frame(0x81, "hello €".as_bytes());
        rx.push(heap_frame(&direct, 10, &releases));
        let m = rx.recv_owned(&mut ()).unwrap().unwrap();
        assert_eq!(m.text(), Some("hello €"));
        let f = m.into_frame().expect("direct message is frame-backed");
        assert_eq!(&*f, "hello €".as_bytes());
        assert_eq!(releases.get(), 0);
        drop(f);
        assert_eq!(releases.get(), 1);

        let split = frame(0x81, "split 𝄞".as_bytes());
        rx.push(heap_frame(&split[..4], 11, &releases));
        assert!(rx.recv_owned(&mut ()).unwrap().is_none());
        assert_eq!(releases.get(), 2);
        rx.push(heap_frame(&split[4..], 12, &releases));
        let m = rx.recv_owned(&mut ()).unwrap().unwrap();
        assert_eq!(m.text(), Some("split 𝄞"));
        assert_eq!(m.rx_timestamp(), 11);
        assert!(matches!(m.payload(), Payload::Bytes(_)));
        assert_eq!(m.into_payload().into_vec(), "split 𝄞".as_bytes());
        assert_eq!(releases.get(), 3);
    }

    /// An empty message coalesced in front of a non-empty message returns `Payload::Bytes(vec![])`
    /// without pinning the RX frame, so dropping the second message releases the backing RX frame
    /// even while the empty `OwnedMessage` is still held.
    #[test]
    fn coalesced_empty_message_does_not_pin_rx_frame() {
        let releases = Rc::new(Cell::new(0));
        let mut wire = Vec::new();
        wire.extend_from_slice(&[0x81, 0x00]);
        wire.extend_from_slice(&frame(0x81, b"hello"));

        let mut rx = WsRx::new(Raw::new(), Config::new(Role::Client, Limits::default()));
        rx.push(heap_frame(&wire, 99, &releases));

        let empty = rx.recv_owned(&mut ()).unwrap().expect("empty message");
        assert_eq!(empty.kind(), Kind::Text);
        assert_eq!(empty.text(), Some(""));
        assert_eq!(empty.rx_timestamp(), 99);
        assert!(matches!(empty.payload(), Payload::Bytes(b) if b.is_empty()));

        let hello = rx.recv_owned(&mut ()).unwrap().expect("second message");
        assert_eq!(hello.kind(), Kind::Text);
        assert_eq!(hello.text(), Some("hello"));
        assert_eq!(hello.rx_timestamp(), 99);
        assert!(matches!(hello.payload(), Payload::Frame(_)));
        assert!(rx.recv_owned(&mut ()).unwrap().is_none());
        assert_eq!(releases.get(), 0);

        drop(hello);
        assert_eq!(releases.get(), 1, "dropping hello must release the RX frame while empty is still held");
        drop(empty);
        assert_eq!(releases.get(), 1);
    }
}
