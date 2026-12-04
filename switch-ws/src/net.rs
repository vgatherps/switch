//! Connecting, accepting, and the connection types. [`connect`] opens a `wss://` connection
//! ([`Wss`]), [`connect_ws`] a `ws://` one, and [`accept_ws`] serves the `ws://` upgrade on an
//! accepted stream (both [`Ws`]). Each takes a TCP stream that is already connected or
//! accepted, with the handle of the Net it came from.
//!
//! Calls that wait on the peer wait as long as it is silent; bound them with
//! [`within`](switch_net::within).

use std::convert::Infallible;
use std::fmt;
use std::sync::Arc;
use std::task::Poll;

use rustls::ClientConfig;
pub use switch_tls::net::SetupError;
use switch_tls::net::{SwitchTx, send_bytes, tls_connect};
use switch_tls::{TlsRx, TlsTx, TxError as TlsTxError};
use switch_net::{Error as NetError, NetHandle, TcpFrame, TcpRx, TcpStream};

use crate::lower::{PlainRx, PlainTx};
use crate::raw::Raw;
use crate::rx::{Config, Kind, Limits, Message, OwnedMessage, Role, WsRx};
use crate::session::{Input, InputEnd, Session};
pub use crate::tx::Failure;
use crate::tx::{TxCore, TxError, max_control_frame};
pub use crate::upgrade::ConnectOptions;
use crate::upgrade::{self, UpgradeError};

/// Raw TCP sends nothing of its own and ends with FIN alone.
impl PlainTx for SwitchTx {
    const CLOSE_RECORD_LEN: Option<usize> = None;

    fn has_pending(&self) -> bool {
        false
    }

    fn take_pending(&mut self, _: switch_net::OwnedFrame) -> Result<Option<switch_net::ImmutableFrame>, NetError> {
        Ok(None)
    }

    fn seal_close(&mut self, _: switch_net::OwnedFrame) -> Result<Option<switch_net::ImmutableFrame>, NetError> {
        Ok(None)
    }
}

/// Why a call failed.
///
/// [`connect`], [`connect_ws`] and [`accept_ws`] fail with:
///
/// | Error | When |
/// |---|---|
/// | `Config(SetupError::ForeignHandle)` | The stream does not belong to the handle's Net. Nothing was sent. |
/// | `Config(SetupError::RoomTooSmall { room, need })` | A frame's room cannot carry the largest WebSocket control frame: 131 B for a client, 127 B for the server, and over TLS 76 B more of record overhead. The socket's send buffer or the Net's frame size is too small, or a valid TLS `max_fragment_size` is below 136. Nothing was sent. |
/// | `Failed(Failure::Dead)` | The socket had already closed or reset. |
/// | `Handshake(msg)` | `connect` only: `host` is not a valid server name, the server negotiated a version other than TLS 1.3, or the handshake ended in an unexpected state. |
/// | `Tls(e)` | `connect` only: rustls refused the TLS config (nothing was sent), the TLS handshake failed, or during the upgrade a record failed or TCP ended without close_notify. For handshake or receive failures, the call waits for the owed alert (if any) and FIN to be acknowledged or the connection to end. |
/// | `Recv(e)` | TCP receive failed: a reset, or the peer's FIN during the TLS handshake or a `ws://` upgrade. |
/// | `Send(e)` | Sending the TLS handshake, the upgrade request or the 101 response failed. |
/// | `Upgrade(e)` | The upgrade was refused; see [`UpgradeError`]. |
///
/// `send`, `close` and [`WsSender::send`] fail with the errors below. Each refusal sends
/// nothing, except a `Failed` that happens during the call.
///
/// | Error | When |
/// |---|---|
/// | `Failed(f)` | A stored failure, or `Failed(Dead)` when the send side discovers the socket has died. `recv` can still parse buffered input after a send-side `Dead`. |
/// | `Closed` | `send` after our close, after the peer's close arrived, or after `linger`; `close` after `linger`. |
/// | `TooBig { max_send }` | `send` of a message over [`Limits::max_send`]. |
/// | `InvalidText` | `send` of a Text message that is not UTF-8. |
/// | `InvalidClose` | `close` with a code a peer may not send (allowed: 1000 to 1003, 1007 to 1014, 3000 to 4999) or a reason over 123 B. |
///
/// `recv`, `recv_with_sender` and `linger` fail only with `Failed`.
#[derive(Debug)]
pub enum Error {
    /// TCP receive failed during setup (the upgrade).
    Recv(NetError),
    /// The TLS handshake failed, or a record during the upgrade.
    Tls(switch_tls::Error),
    /// Sending the upgrade failed below WebSocket (TLS or TCP).
    Send(TlsTxError<NetError>),
    /// The handshake could not start, negotiated a version other than TLS 1.3, or ended in a
    /// state other than application traffic.
    Handshake(String),
    /// The server refused or botched the WebSocket upgrade.
    Upgrade(UpgradeError),
    /// A send after a close, or a send or close after `linger`.
    Closed,
    /// The connection could not be set up (a handle from another Net, or a frame room below
    /// the largest WebSocket control frame); nothing was sent.
    Config(SetupError),
    /// A stored connection failure, or a send-side `Dead` result. After send-side `Dead`,
    /// `recv` can still read a buffered peer WebSocket close frame and return `Ok(None)`.
    Failed(Failure),
    /// A Text message that is not UTF-8; nothing was sent.
    InvalidText,
    /// A close code we may not send, or a reason over 123 B; nothing was sent.
    InvalidClose,
    /// A message over the connection's `Limits::max_send`; nothing was sent.
    TooBig { max_send: usize },
}

impl From<TxError> for Error {
    fn from(e: TxError) -> Self {
        match e {
            TxError::Closed => Self::Closed,
            TxError::Failed(f) => Self::Failed(f),
            TxError::TooBig { max_send } => Self::TooBig { max_send },
            TxError::InvalidText => Self::InvalidText,
            TxError::InvalidClose => Self::InvalidClose,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Recv(e) => write!(f, "tcp receive: {e}"),
            Self::Tls(e) => write!(f, "{e}"),
            Self::Send(e) => write!(f, "send: {e}"),
            Self::Handshake(e) => write!(f, "tls handshake: {e}"),
            Self::Upgrade(e) => write!(f, "websocket upgrade: {e}"),
            Self::Closed => f.write_str("websocket closed for sending"),
            Self::Config(e) => write!(f, "setup: {e}"),
            Self::Failed(e) => write!(f, "connection failed: {e:?}"),
            Self::InvalidText => f.write_str("text message is not UTF-8"),
            Self::InvalidClose => f.write_str("close code not sendable or reason over 123 B"),
            Self::TooBig { max_send } => write!(f, "message over {max_send} B"),
        }
    }
}

impl std::error::Error for Error {}

impl From<switch_tls::net::Error> for Error {
    fn from(e: switch_tls::net::Error) -> Self {
        match e {
            switch_tls::net::Error::Recv(e) => Self::Recv(e),
            switch_tls::net::Error::Tls(e) => Self::Tls(e),
            switch_tls::net::Error::Send(e) => Self::Send(e),
            switch_tls::net::Error::Handshake(e) => Self::Handshake(e),
            switch_tls::net::Error::Setup(e) => e.into(),
        }
    }
}

/// A socket that died before setup is the same failure as one that dies later.
impl From<SetupError> for Error {
    fn from(e: SetupError) -> Self {
        match e {
            SetupError::Dead => Self::Failed(Failure::Dead),
            e => Self::Config(e),
        }
    }
}

/// The upgrade's sends.
impl From<TlsTxError<NetError>> for Error {
    fn from(e: TlsTxError<NetError>) -> Self {
        Self::Send(e)
    }
}

impl From<NetError> for Error {
    fn from(e: NetError) -> Self {
        Self::Send(TlsTxError::Lower(e))
    }
}

impl From<Infallible> for Error {
    fn from(e: Infallible) -> Self {
        match e {}
    }
}

/// Opens a `wss://` connection on `stream`, a TCP stream connected from `handle`'s Net: the
/// TLS 1.3 handshake, then the WebSocket upgrade for `path`. The connection keeps to `limits`.
/// Errors are listed on [`Error`].
///
/// `host` is the TLS server name (checked against the certificate) and the upgrade's `Host`
/// header; `port` is the server's port, named in `Host` only when it is not 443. `config`
/// decides certificate checking and the crypto provider. Only TLS 1.3 is accepted (see
/// [`tls_connect`]), and `config.max_fragment_size` must be unset or in 136..=16389.
/// The stream and server name are checked first. If those checks succeed, values outside
/// rustls's range 32..=16389 return `Tls(Tls(BadMaxFragmentSize))`; a valid value below 136
/// returns `Config(RoomTooSmall)`.
///
/// The call waits on the server for the handshake and upgrade response. A failing
/// handshake waits until its alert and FIN are acknowledged or the connection ends: bound it with
/// [`within`](switch_net::within). Dropping the future drops the stream.
pub async fn connect(
    handle: &NetHandle,
    stream: TcpStream,
    config: Arc<ClientConfig>,
    host: &str,
    port: u16,
    path: &str,
    limits: Limits,
) -> Result<Wss, Error> {
    connect_with_headers(handle, stream, config, host, port, path, &[], limits).await
}

/// Like [`connect`], appending caller-supplied HTTP headers (such as `Authorization`, `Origin`,
/// or API keys) to the WebSocket upgrade request.
///
/// Header names must be valid HTTP tokens, values must not contain CR/LF/NUL, and headers owned
/// by the WebSocket handshake (`Host`, `Upgrade`, `Connection`, `Sec-WebSocket-*`) cannot be
/// overridden; invalid headers fail immediately with `Error::Upgrade(UpgradeError::Malformed(_))`
/// without sending anything.
#[allow(clippy::too_many_arguments)]
pub async fn connect_with_headers(
    handle: &NetHandle,
    stream: TcpStream,
    config: Arc<ClientConfig>,
    host: &str,
    port: u16,
    path: &str,
    headers: &[(&str, &str)],
    limits: Limits,
) -> Result<Wss, Error> {
    let (request, key) = upgrade::request_with_headers(host, port, 443, path, rand::random(), headers)
        .map_err(Error::Upgrade)?;
    let mut tls = tls_connect(handle, stream, config, host, max_control_frame(Role::Client)).await?;
    send_bytes(&mut tls.tx, request.as_bytes()).await?;
    let mut head = Vec::new();
    loop {
        if !tls.ready().await? {
            return Err(Error::Upgrade(UpgradeError::Closed));
        }
        let (taken, done) = upgrade::read_head(&mut head, tls.rx.current()).map_err(Error::Upgrade)?;
        tls.rx.consume(taken);
        if done {
            break;
        }
    }
    upgrade::check(&head, &key).map_err(Error::Upgrade)?;
    Ok(Conn(session(tls.rx, tls.tx, tls.tcp, Config::new(Role::Client, limits))))
}

/// Like [`connect`], configured with [`ConnectOptions`] (custom HTTP Upgrade request headers
/// such as `Authorization`, `X-API-Key`, or `Origin`, plus message [`Limits`]).
#[allow(clippy::too_many_arguments)]
pub async fn wss_connect_with(
    handle: &NetHandle,
    stream: TcpStream,
    config: Arc<ClientConfig>,
    host: &str,
    port: u16,
    path: &str,
    options: &ConnectOptions,
) -> Result<Wss, Error> {
    let headers: Vec<(&str, &str)> =
        options.extra_headers().iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    connect_with_headers(handle, stream, config, host, port, path, &headers, options.limits).await
}

/// Opens a `ws://` connection on `stream`, a TCP stream connected from `handle`'s Net: the
/// WebSocket upgrade for `path`. The connection keeps to `limits`. Errors are listed on
/// [`Error`].
///
/// `host` is the upgrade's `Host` header; `port` is the server's port, named in `Host` only
/// when it is not 80. The call waits on the server for the upgrade response: bound it with
/// [`within`](switch_net::within).
pub async fn connect_ws(
    handle: &NetHandle,
    stream: TcpStream,
    host: &str,
    port: u16,
    path: &str,
    limits: Limits,
) -> Result<Ws, Error> {
    connect_ws_with_headers(handle, stream, host, port, path, &[], limits).await
}

/// Like [`connect_ws`], appending caller-supplied HTTP headers to the WebSocket upgrade request.
/// See [`connect_with_headers`] for header validation rules.
#[allow(clippy::too_many_arguments)]
pub async fn connect_ws_with_headers(
    handle: &NetHandle,
    stream: TcpStream,
    host: &str,
    port: u16,
    path: &str,
    headers: &[(&str, &str)],
    limits: Limits,
) -> Result<Ws, Error> {
    let (request, key) = upgrade::request_with_headers(host, port, 80, path, rand::random(), headers)
        .map_err(Error::Upgrade)?;
    let (mut tcp, tcp_tx) = stream.split();
    let mut tx = SwitchTx::new(handle, tcp_tx, max_control_frame(Role::Client)).await?;
    send_bytes(&mut tx, request.as_bytes()).await?;
    let mut rx = Raw::new();
    let head = read_head(&mut rx, &mut tx, &mut tcp).await?;
    upgrade::check(&head, &key).map_err(Error::Upgrade)?;
    Ok(Conn(session(rx, tx, tcp, Config::new(Role::Client, limits))))
}

/// Like [`connect_ws`], configured with [`ConnectOptions`] (custom HTTP Upgrade request headers
/// and message [`Limits`]).
pub async fn ws_connect_with(
    handle: &NetHandle,
    stream: TcpStream,
    host: &str,
    port: u16,
    path: &str,
    options: &ConnectOptions,
) -> Result<Ws, Error> {
    let headers: Vec<(&str, &str)> =
        options.extra_headers().iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    connect_ws_with_headers(handle, stream, host, port, path, &headers, options.limits).await
}

/// Serves the `ws://` upgrade on `stream`, a TCP stream accepted from `handle`'s Net: reads
/// the client's request and answers `101 Switching Protocols`. The connection keeps to
/// `limits`. Errors are listed on [`Error`].
///
/// Any path is accepted. Offers of extensions or subprotocols are ignored, and none is
/// selected. The request must be an HTTP/1.1 GET with `Host`, `Upgrade: websocket`,
/// `Connection: upgrade`, `Sec-WebSocket-Version: 13` and one `Sec-WebSocket-Key` that is
/// base64 of 16 bytes, in a head of at most 16 KiB; otherwise the result is `Upgrade(e)` and
/// nothing is sent back. A client that never sends its request keeps the call waiting: bound
/// it with [`within`](switch_net::within).
pub async fn accept_ws(handle: &NetHandle, stream: TcpStream, limits: Limits) -> Result<Ws, Error> {
    let (mut tcp, tcp_tx) = stream.split();
    let mut tx = SwitchTx::new(handle, tcp_tx, max_control_frame(Role::Server)).await?;
    let mut rx = Raw::new();
    let head = read_head(&mut rx, &mut tx, &mut tcp).await?;
    let response = upgrade::accept(&head).map_err(Error::Upgrade)?;
    send_bytes(&mut tx, response.as_bytes()).await?;
    Ok(Conn(session(rx, tx, tcp, Config::new(Role::Server, limits))))
}

/// Reads an HTTP head off plain TCP, through its blank line; what follows stays in `rx`.
async fn read_head(rx: &mut Raw<TcpFrame, SwitchTx>, tx: &mut SwitchTx, tcp: &mut TcpRx) -> Result<Vec<u8>, Error> {
    let mut head = Vec::new();
    loop {
        match rx.chunk(tx)? {
            Some(run) => {
                let (taken, done) = upgrade::read_head(&mut head, run.bytes.as_slice()).map_err(Error::Upgrade)?;
                rx.consume(taken);
                if done {
                    return Ok(head);
                }
            }
            None => rx.push(tcp.recv().await.map_err(Error::Recv)?),
        }
    }
}

/// Transport marker for a `wss://` (TLS 1.3) WebSocket connection ([`Wss`]).
pub enum Tls {}

/// Transport marker for a plain `ws://` WebSocket connection ([`Ws`]).
pub enum Plain {}

mod sealed {
    use super::{Failure, Infallible, PlainRx, PlainTx, Raw, SwitchTx, TcpFrame, TlsRx, TlsTx};

    pub trait Transport {
        type RxError: Into<Failure>;
        type Rx: PlainRx<Frame = TcpFrame, Tx = Self::Tx, Error = Self::RxError>;
        type Tx: PlainTx;
    }

    impl Transport for super::Tls {
        type RxError = switch_tls::Error;
        type Rx = TlsRx<TcpFrame, SwitchTx>;
        type Tx = TlsTx<SwitchTx>;
    }

    impl Transport for super::Plain {
        type RxError = Infallible;
        type Rx = Raw<TcpFrame, SwitchTx>;
        type Tx = SwitchTx;
    }
}

/// An open WebSocket connection over transport `T` ([`Wss`] for `wss://`, [`Ws`] for `ws://`).
/// Use it from one task.
///
/// There is no background task: the connection sends and receives only while a call to
/// `recv`, `recv_owned`, `recv_with_sender`, `send`, `send_text`, `send_binary`, `close` or
/// `linger` runs.
/// What one call leaves goes out during the next: the pong for the newest ping (older ones go
/// unanswered), the echo of the peer's close, and the rest of a message whose `send` was
/// dropped. A program that only sends must still call `recv`.
///
/// `send` and `recv` take `&mut self`, so they cannot run at once. When owning the card, if
/// both ends send more than the other's receive window before reading, both can wait forever;
/// keep sends within the window or alternate them with reads. When sharing a card, `send`
/// waits only while the session's send ring is full.
///
/// To close, call [`close`](Conn::close), then `recv` until it returns `None`, both bounded
/// with [`within`](switch_net::within). The ways a connection ends, as `recv` reports them:
///
/// | Event while receiving | Sent first | `recv` returns |
/// |---|---|---|
/// | The peer's WebSocket close frame | The echo (unless our close went first), close_notify (TLS), FIN | `Ok(None)`, once local output is acknowledged or the connection ends |
/// | The peer breaks the protocol | close_notify (TLS), FIN | `Err(Failed(Protocol(e)))` |
/// | A bad TLS record (`wss://`) | The alert, FIN | `Err(Failed(Tls(Tls(e))))` |
/// | FIN without close_notify (`wss://`), before a WebSocket close frame | FIN | `Err(Failed(Tls(Truncated)))` |
/// | close_notify (`wss://`) or FIN (`ws://`) without a WebSocket close frame | close_notify (TLS), FIN | `Err(Failed(PeerEof))` |
/// | A reset before the peer's WebSocket close frame | Nothing | `Err(Failed(Dead))` |
/// | A reset after the peer's WebSocket close frame | Nothing | `Ok(None)` |
///
/// `Ok(None)` does not wait for the peer's close_notify or FIN. Parsing stops at its
/// WebSocket close frame and later input is discarded. Dropping with unread TCP data can reset
/// the connection; use [`linger`](Conn::linger) to drain until the peer's FIN before dropping.
pub struct Conn<T: sealed::Transport>(Session<T::Rx, T::Tx, TcpRx>);

/// An open `wss://` connection, from [`connect`] or [`connect_with_headers`].
pub type Wss = Conn<Tls>;

/// An open `ws://` connection, client (from [`connect_ws`] / [`connect_ws_with_headers`]) or
/// server (from [`accept_ws`]).
pub type Ws = Conn<Plain>;

/// A send handle held alongside a message returned by [`Conn::recv_with_sender`].
/// It borrows the connection until both the handle and message are no longer used.
pub struct Sender<'a, T: sealed::Transport>(&'a mut TxCore<T::Tx>);

/// A send handle held alongside a message returned by [`Ws::recv_with_sender`].
pub type WsSender<'a> = Sender<'a, Plain>;

/// A send handle held alongside a message returned by [`Wss::recv_with_sender`].
pub type WssSender<'a> = Sender<'a, Tls>;

impl<T: sealed::Transport> Sender<'_, T> {
    /// Sends a message with the same ordering, errors and cancellation behavior as [`Conn::send`].
    /// The payload may borrow the message returned with this handle.
    pub async fn send(&mut self, kind: Kind, payload: &[u8]) -> Result<(), Error> {
        Ok(self.0.send(kind, payload).await?)
    }

    /// Sends a UTF-8 text message without re-validating `text`, as [`Conn::send_text`].
    pub async fn send_text(&mut self, text: &str) -> Result<(), Error> {
        Ok(self.0.send_text(text).await?)
    }

    /// Sends a binary message, as [`Conn::send_binary`].
    pub async fn send_binary(&mut self, data: &[u8]) -> Result<(), Error> {
        Ok(self.0.send_binary(data).await?)
    }
}

impl<T: sealed::Transport> Conn<T> {
    /// The next message. `Ok(None)` after the peer's WebSocket close frame, once local output
    /// is acknowledged or the connection ends; it does not wait for the peer's close_notify or
    /// FIN. A stored failure is returned once owed output is delivered or the connection ends.
    /// After send-side `Failed(Dead)`, buffered input can still contain the peer's WebSocket
    /// close frame and produce `Ok(None)` instead. Messages crossing our WebSocket close frame
    /// are returned until the peer's arrives; later bytes are discarded. Cancellation loses no data.
    pub async fn recv(&mut self) -> Result<Option<Message<'_>>, Error> {
        self.0.recv().await.map_err(Error::Failed)
    }

    /// Receives as [`Conn::recv`], and also lends a sender, so the message's bytes can be sent
    /// (for an echo or reply) without copying them into a buffer of the caller's. Sending still
    /// copies them into the outgoing frame, or into the send buffer for a message longer than a
    /// frame.
    pub async fn recv_with_sender(&mut self) -> Result<Option<(Message<'_>, Sender<'_, T>)>, Error> {
        Ok(self.0.recv_with_sender().await.map_err(Error::Failed)?.map(|(message, tx)| (message, Sender(tx))))
    }

    /// Receives the next message as an owned (`'static`) [`OwnedMessage`], without borrowing
    /// the connection. Single-frame messages backed by an RX buffer arrive zero-copy as
    /// [`Payload::Frame`](crate::Payload::Frame); straddling, fragmented, or masked-coalesced
    /// messages fall back to [`Payload::Bytes`](crate::Payload::Bytes).
    pub async fn recv_owned(&mut self) -> Result<Option<OwnedMessage>, Error> {
        self.0.recv_owned().await.map_err(Error::Failed)
    }

    /// Non-blocking [`recv`](Self::recv): drains any immediately available TCP frames, answers
    /// incoming Ping/Close control frames, services ready outgoing work without waiting, and
    /// returns:
    /// - `Ok(Poll::Ready(Some(msg)))` when a complete data message is ready,
    /// - `Ok(Poll::Ready(None))` once the close handshake completed cleanly,
    /// - `Ok(Poll::Pending)` when still open with no complete message ready yet,
    /// - `Err(Error::Failed(f))` if the connection failed and owed output finished.
    pub fn try_recv(&mut self) -> Result<Poll<Option<Message<'_>>>, Error> {
        self.0.try_recv().map_err(Error::Failed)
    }

    /// Non-blocking control-frame service for send-heavy tasks that do not continuously call
    /// [`recv`](Self::recv).
    ///
    /// Drains immediately available TCP input until no more bytes are ready or a complete data
    /// message is buffered (leaving that message unread for a later [`recv`](Self::recv) or
    /// [`try_recv`](Self::try_recv)), answers any received Ping/Close frames, and flushes ready
    /// outgoing control frames, `close_notify`, or FIN without waiting.
    ///
    /// Returns `Ok(Poll::Pending)` while open, `Ok(Poll::Ready(()))` once closed cleanly, or
    /// `Err(Error::Failed(f))` on failure.
    pub fn poll_control(&mut self) -> Result<Poll<()>, Error> {
        self.0.poll_control().map_err(Error::Failed)
    }

    /// Sends `payload` as one message, after what earlier calls left, and returns once all of
    /// it is handed to TCP. A message that fits one frame goes out as one WebSocket frame; a
    /// longer one is copied once into a buffer and sent a WebSocket frame at a time. It is never
    /// interleaved with another message. Errors are listed on [`Error`].
    ///
    /// Dropped before the message is accepted, nothing of it is sent. A message that fits one
    /// frame is accepted once a frame is free, a longer one once it is copied. After that it
    /// goes out whole, finished by the next `send`, `close` or `recv`.
    pub async fn send(&mut self, kind: Kind, payload: &[u8]) -> Result<(), Error> {
        Ok(self.0.send(kind, payload).await?)
    }

    /// Sends a UTF-8 text message, skipping the redundant UTF-8 scan that `send(Kind::Text, ..)`
    /// performs on `&[u8]`. Same ordering, errors (other than `InvalidText`) and cancellation
    /// behavior as [`Conn::send`].
    pub async fn send_text(&mut self, text: &str) -> Result<(), Error> {
        Ok(self.0.send_text(text).await?)
    }

    /// Sends a binary message, as [`Conn::send`] with [`Kind::Binary`].
    pub async fn send_binary(&mut self, data: &[u8]) -> Result<(), Error> {
        Ok(self.0.send_binary(data).await?)
    }

    /// The peer's close status and reason once its WebSocket close frame arrived (at the latest when
    /// `recv` returned `None`); `None` if it sent none. A close without a status reads as 1005.
    /// A status a peer may not send reads as 1002: the close handshake still completes, and
    /// 1002 is what was echoed.
    pub fn peer_close(&self) -> Option<(u16, &str)> {
        peer_close(self.0.rx.peer_close()?)
    }

    /// Sends a WebSocket close frame (`code`, `reason`), after any message in progress, and returns
    /// once it is handed to TCP. Receiving goes on: `recv` returns messages that crossed it,
    /// then `None` after the peer's echo and local-output completion or connection end.
    /// It does not wait for the peer's FIN. A peer that never echoes keeps `recv` waiting:
    /// bound it.
    ///
    /// `code` must be one a peer may send (1000 to 1003, 1007 to 1014, 3000 to 4999) and
    /// `reason` at most 123 B; otherwise `InvalidClose`, with nothing sent. A second `close`, or
    /// one after the peer's close arrived, returns `Ok` and sends no WebSocket close frame
    /// of its own; any queued echo of the peer's close frame still goes out.
    /// If the future is dropped once started, the WebSocket close frame stays queued and the next
    /// `recv` sends it.
    pub async fn close(&mut self, code: u16, reason: &str) -> Result<(), Error> {
        Ok(self.0.close(code, reason).await?)
    }

    /// Ends without our own WebSocket close frame: one already sealed still goes out, but one only
    /// queued, and the unsent rest of a dropped `send`, are dropped. Sends close_notify (over TLS,
    /// unless TLS failed) and FIN, then reads and drops what the peer sends until its FIN, so
    /// dropping the connection afterwards sends no reset. Use it after a failure while the peer may
    /// still be sending.
    ///
    /// `Err(Failed(Dead))` if the socket reset before the peer's close; other failures are not
    /// reported. Waits for the peer's FIN: bound it. Afterwards `send` and `close` fail.
    pub async fn linger(&mut self) -> Result<(), Error> {
        self.0.linger().await.map_err(Error::Failed)
    }
}

/// A received close payload as status and reason (the receive core validated it).
fn peer_close(p: &[u8]) -> Option<(u16, &str)> {
    Some(match p {
        [] => (1005, ""),
        [a, b, reason @ ..] => {
            let reason = core::str::from_utf8(reason).expect("the receive core validated the reason");
            (u16::from_be_bytes([*a, *b]), reason)
        }
        [_] => unreachable!("the receive core refuses a 1-byte close"),
    })
}

/// A connection's halves and TCP input, with its role and limits.
fn session<R, T>(rx: R, tx: T, tcp: TcpRx, config: Config) -> Session<R, T, TcpRx>
where
    R: PlainRx<Frame = TcpFrame, Tx = T>,
    T: PlainTx,
    R::Error: Into<Failure>,
{
    Session::new(WsRx::new(rx, config), TxCore::new(tx, &config), tcp)
}

impl Input for TcpRx {
    type Frame = TcpFrame;

    async fn recv(&mut self) -> Result<TcpFrame, InputEnd> {
        // switch-net reports a reset after the peer's FIN as the reset, not `Finished`
        TcpRx::recv(self).await.map_err(|e| match e {
            NetError::Finished => InputEnd::Fin,
            _ => InputEnd::Reset,
        })
    }

    fn try_recv(&mut self) -> Option<Result<TcpFrame, InputEnd>> {
        match TcpRx::try_recv(self) {
            Ok(Some(frame)) => Some(Ok(frame)),
            Ok(None) => None,
            Err(NetError::Finished) => Some(Err(InputEnd::Fin)),
            Err(_) => Some(Err(InputEnd::Reset)),
        }
    }
}
