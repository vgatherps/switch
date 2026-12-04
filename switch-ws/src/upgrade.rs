//! The WebSocket upgrade (RFC 6455 §4.1, §4.2), without I/O. Client: the request to send, the
//! response head gathered from received runs, and its check. Server: the request's check and
//! the 101 to send. Bytes after the head stay with the lower layer for the WebSocket receive.

use std::fmt;

use sha1::{Digest, Sha1};

/// Most bytes of an upgrade head (request or response) accepted.
const MAX_HEAD: usize = 16 * 1024;

/// Why a WebSocket upgrade failed, inside `Error::Upgrade`. The clients (`connect`,
/// `connect_ws`) check the server's response; the server (`accept_ws`) checks the client's
/// request and sends nothing back when it refuses one.
///
/// Both sides read the head through its blank line, at most 16 KiB, and parse at most 64
/// header lines.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpgradeError {
    /// The head is over 16 KiB (16384 B, the blank line included).
    HeadTooBig,
    /// `wss://` only: the server sent close_notify before the head ended. (Over `ws://` a FIN
    /// there is `Error::Recv`.)
    Closed,
    /// The head is not valid HTTP, or has more than 64 header lines; httparse's reason.
    Malformed(String),
    /// The head parsed as incomplete.
    Incomplete,
    /// Client: the response's status is not 101; the status.
    Status(Option<u16>),
    /// Server: the request is not a GET; the method.
    Method(Option<String>),
    /// Server: the request is not HTTP/1.1.
    NotHttp11,
    /// Server: the request has no `Host` header.
    NoHost,
    /// No `Upgrade: websocket` header (either side).
    NoUpgradeWebsocket,
    /// No `upgrade` token in the `Connection` headers (either side).
    NoConnectionUpgrade,
    /// Server: the request's `Sec-WebSocket-Version` is missing or not 13.
    Version,
    /// Server: the request has no `Sec-WebSocket-Key`.
    NoKey,
    /// Server: the request's key is not base64 of 16 bytes.
    BadKey,
    /// Client: the response's `Sec-WebSocket-Accept` is missing or does not answer our key.
    WrongAccept,
    /// Client: the response selects an extension or subprotocol, which we never offer; the
    /// header named.
    Unrequested(&'static str),
    /// `Sec-WebSocket-Key` (server) or `Sec-WebSocket-Accept` (client) occurs more than once;
    /// the header named.
    Duplicate(&'static str),
}

impl fmt::Display for UpgradeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::HeadTooBig => write!(f, "head over {MAX_HEAD} B"),
            Self::Closed => f.write_str("stream ended before the head"),
            Self::Malformed(e) => write!(f, "malformed head: {e}"),
            Self::Incomplete => f.write_str("incomplete head"),
            Self::Status(code) => write!(f, "status {code:?}, not 101"),
            Self::Method(m) => write!(f, "method {m:?}, not GET"),
            Self::NotHttp11 => f.write_str("not HTTP/1.1"),
            Self::NoHost => f.write_str("no Host"),
            Self::NoUpgradeWebsocket => f.write_str("no Upgrade: websocket"),
            Self::NoConnectionUpgrade => f.write_str("no Connection: upgrade"),
            Self::Version => f.write_str("no Sec-WebSocket-Version: 13"),
            Self::NoKey => f.write_str("no Sec-WebSocket-Key"),
            Self::BadKey => f.write_str("Sec-WebSocket-Key not base64 of 16 bytes"),
            Self::WrongAccept => f.write_str("wrong Sec-WebSocket-Accept"),
            Self::Unrequested(h) => write!(f, "unrequested {h}"),
            Self::Duplicate(h) => write!(f, "more than one {h}"),
        }
    }
}

impl std::error::Error for UpgradeError {}

/// Options for opening a client WebSocket connection with [`crate::net::ws_connect_with`] or
/// [`crate::net::wss_connect_with`].
///
/// Combines message [`Limits`](crate::Limits) with optional custom HTTP Upgrade request headers
/// (such as `Authorization`, `X-API-Key`, or `Origin`). Header names and values are validated
/// against RFC 9110 §5.6.2 / §5.5 rules when building the upgrade request; reserved WebSocket
/// handshake headers (`Host`, `Upgrade`, `Connection`, `Sec-WebSocket-*`) cannot be overridden.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConnectOptions {
    /// Receive and send message size limits.
    pub limits: crate::Limits,
    headers: Vec<(String, String)>,
}

impl ConnectOptions {
    /// Creates default options with [`Limits::default`](crate::Limits::default) and no extra headers.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the message size limits.
    pub fn limits(mut self, limits: crate::Limits) -> Self {
        self.limits = limits;
        self
    }

    /// Appends one custom HTTP Upgrade request header (e.g. `"Authorization"`, `"X-API-Key"`, `"Origin"`).
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Appends multiple custom HTTP Upgrade request headers.
    pub fn headers<K, V>(mut self, headers: impl IntoIterator<Item = (K, V)>) -> Self
    where
        K: Into<String>,
        V: Into<String>,
    {
        for (name, value) in headers {
            self.headers.push((name.into(), value.into()));
        }
        self
    }

    /// The configured extra HTTP Upgrade request headers, in insertion order.
    pub fn extra_headers(&self) -> &[(String, String)] {
        &self.headers
    }
}

/// The upgrade request for `path` on `host:port` with the 16 random bytes `key`, and the
/// base64 key the response must answer. `default_port` is the scheme's (wss 443, ws 80).
#[cfg(test)]
pub(crate) fn request(host: &str, port: u16, default_port: u16, path: &str, key: [u8; 16]) -> (String, String) {
    request_with_headers(host, port, default_port, path, key, &[]).expect("no extra headers")
}

/// Like [`request`], appending caller-supplied HTTP headers (such as `Authorization`, `Origin`,
/// or API keys). Rejects header names that are not valid HTTP tokens, values containing RFC 9110
/// §5.5 CTLs, or headers reserved by the WebSocket handshake itself.
pub(crate) fn request_with_headers(
    host: &str,
    port: u16,
    default_port: u16,
    path: &str,
    key: [u8; 16],
    extra_headers: &[(&str, &str)],
) -> Result<(String, String), UpgradeError> {
    use std::fmt::Write as _;

    for &(name, value) in extra_headers {
        if name.is_empty() || !name.bytes().all(is_tchar) {
            return Err(UpgradeError::Malformed(format!("invalid header name: {name:?}")));
        }
        if value.bytes().any(|b| b == 0x7f || (b < 0x20 && b != b'\t')) {
            return Err(UpgradeError::Malformed(format!("invalid value for header {name}")));
        }
        if is_reserved_upgrade_header(name) {
            return Err(UpgradeError::Malformed(format!("reserved upgrade header: {name}")));
        }
    }

    let key = data_encoding::BASE64.encode(&key);
    let mut request = format!(
        "GET {path} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n",
        host = host_header(host, port, default_port),
    );
    for &(name, value) in extra_headers {
        let _ = write!(request, "{name}: {value}\r\n");
    }
    request.push_str("\r\n");
    Ok((request, key))
}

/// RFC 9110 §5.6.2 HTTP token characters.
fn is_tchar(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

fn is_reserved_upgrade_header(name: &str) -> bool {
    name.eq_ignore_ascii_case("host")
        || name.eq_ignore_ascii_case("upgrade")
        || name.eq_ignore_ascii_case("connection")
        || name
            .as_bytes()
            .get(..14)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"sec-websocket-"))
}

/// Moves the bytes of `run` that belong to the head into `head`: how many it took,
/// and whether the head (through its blank line) is now complete. A head over `MAX_HEAD`
/// bytes is refused, complete or not.
pub(crate) fn read_head(head: &mut Vec<u8>, run: &[u8]) -> Result<(usize, bool), UpgradeError> {
    let before = head.len();
    head.extend_from_slice(run);
    let end = head.windows(4).position(|w| w == b"\r\n\r\n").map(|at| at + 4);
    let taken = end.unwrap_or(head.len());
    head.truncate(taken);
    if head.len() > MAX_HEAD {
        return Err(UpgradeError::HeadTooBig);
    }
    Ok((taken - before, end.is_some()))
}

/// RFC 6455 §4.2.2: status 101, `Upgrade: websocket`, `Connection: upgrade`, the accept key
/// derived from `key`, and no extension or subprotocol (we offer neither).
pub(crate) fn check(head: &[u8], key: &str) -> Result<(), UpgradeError> {
    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut parsed = httparse::Response::new(&mut headers);
    match parsed.parse(head) {
        Ok(httparse::Status::Complete(_)) => {}
        Ok(httparse::Status::Partial) => return Err(UpgradeError::Incomplete),
        Err(e) => return Err(UpgradeError::Malformed(e.to_string())),
    }
    if parsed.code != Some(101) {
        return Err(UpgradeError::Status(parsed.code));
    }
    let header = |name: &str| parsed.headers.iter().find(|h| h.name.eq_ignore_ascii_case(name)).map(|h| h.value);
    if !header("upgrade").is_some_and(|v| v.trim_ascii().eq_ignore_ascii_case(b"websocket")) {
        return Err(UpgradeError::NoUpgradeWebsocket);
    }
    if !connection_upgrade(parsed.headers) {
        return Err(UpgradeError::NoConnectionUpgrade);
    }
    if single(parsed.headers, "Sec-WebSocket-Accept")?.map(|v| v.trim_ascii()) != Some(accept_key(key).as_bytes()) {
        return Err(UpgradeError::WrongAccept);
    }
    // RFC 6455 §4.1: the server may select only what the client offered.
    for unrequested in ["Sec-WebSocket-Extensions", "Sec-WebSocket-Protocol"] {
        if header(unrequested).is_some() {
            return Err(UpgradeError::Unrequested(unrequested));
        }
    }
    Ok(())
}

/// The server's answer to a client's upgrade request head (RFC 6455 §4.2.1, §4.2.2): an
/// HTTP/1.1 GET with `Host`, `Upgrade: websocket`, `Connection: upgrade`,
/// `Sec-WebSocket-Version: 13` and a `Sec-WebSocket-Key` that is base64 of 16 bytes gets the 101
/// response. No extension or subprotocol is selected, so offers of them are ignored.
pub(crate) fn accept(head: &[u8]) -> Result<String, UpgradeError> {
    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut parsed = httparse::Request::new(&mut headers);
    match parsed.parse(head) {
        Ok(httparse::Status::Complete(_)) => {}
        Ok(httparse::Status::Partial) => return Err(UpgradeError::Incomplete),
        Err(e) => return Err(UpgradeError::Malformed(e.to_string())),
    }
    if parsed.method != Some("GET") {
        return Err(UpgradeError::Method(parsed.method.map(str::to_owned)));
    }
    // httparse reads HTTP/1.0 (0) and HTTP/1.1 (1) only
    if parsed.version != Some(1) {
        return Err(UpgradeError::NotHttp11);
    }
    let header = |name: &str| parsed.headers.iter().find(|h| h.name.eq_ignore_ascii_case(name)).map(|h| h.value);
    if !header("upgrade").is_some_and(|v| v.trim_ascii().eq_ignore_ascii_case(b"websocket")) {
        return Err(UpgradeError::NoUpgradeWebsocket);
    }
    if !connection_upgrade(parsed.headers) {
        return Err(UpgradeError::NoConnectionUpgrade);
    }
    if header("host").is_none() {
        return Err(UpgradeError::NoHost);
    }
    if header("sec-websocket-version").map(|v| v.trim_ascii()) != Some(b"13") {
        return Err(UpgradeError::Version);
    }
    let key = single(parsed.headers, "Sec-WebSocket-Key")?.ok_or(UpgradeError::NoKey)?.trim_ascii();
    if data_encoding::BASE64.decode(key).map(|k| k.len()) != Ok(16) {
        return Err(UpgradeError::BadKey);
    }
    let key = core::str::from_utf8(key).expect("valid base64 is ASCII");
    Ok(format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Accept: {}\r\n\r\n",
        accept_key(key)
    ))
}

/// The value of the header `name`, which may occur at most once (RFC 6455 §4.1, §4.2.1).
fn single<'h>(headers: &[httparse::Header<'h>], name: &'static str) -> Result<Option<&'h [u8]>, UpgradeError> {
    let mut found = headers.iter().filter(|h| h.name.eq_ignore_ascii_case(name));
    let first = found.next().map(|h| h.value);
    match found.next() {
        Some(_) => Err(UpgradeError::Duplicate(name)),
        None => Ok(first),
    }
}

/// Whether the `Connection` fields, together one comma-separated list (RFC 9110 §5.2, §5.3),
/// hold the token `upgrade`.
fn connection_upgrade(headers: &[httparse::Header<'_>]) -> bool {
    headers
        .iter()
        .filter(|h| h.name.eq_ignore_ascii_case("connection"))
        .flat_map(|h| h.value.split(|&b| b == b','))
        .any(|t| t.trim_ascii().eq_ignore_ascii_case(b"upgrade"))
}

/// Sec-WebSocket-Accept for `key` (RFC 6455 §4.2.2).
fn accept_key(key: &str) -> String {
    let mut sha1 = Sha1::new();
    sha1.update(key.as_bytes());
    sha1.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    data_encoding::BASE64.encode(&sha1.finalize())
}

/// RFC 7230 §5.4: the port only when it is not the scheme's default.
fn host_header(host: &str, port: u16, default_port: u16) -> String {
    if port == default_port { host.to_owned() } else { format!("{host}:{port}") }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "dGhlIHNhbXBsZSBub25jZQ==";

    /// A valid 101 for `KEY` with `extra` header lines, minus any line naming `drop`.
    fn response(extra: &str, drop: &str) -> Vec<u8> {
        let lines = [
            "HTTP/1.1 101 Switching Protocols".to_owned(),
            "Upgrade: websocket".to_owned(),
            "Connection: Upgrade".to_owned(),
            format!("Sec-WebSocket-Accept: {}", accept_key(KEY)),
        ];
        let mut head = String::new();
        for line in lines.iter().filter(|l| drop.is_empty() || !l.starts_with(drop)) {
            head.push_str(line);
            head.push_str("\r\n");
        }
        head.push_str(extra);
        head.push_str("\r\n");
        head.into_bytes()
    }

    fn error(head: &[u8]) -> UpgradeError {
        check(head, KEY).expect_err("an upgrade error")
    }

    #[test]
    // sha1 uses aarch64 SHA intrinsics Miri does not run; no unsafe of ours here
    #[cfg_attr(miri, ignore)]
    fn valid_response_passes() {
        check(&response("", ""), KEY).unwrap();
        check(&response("Connection: keep-alive, Upgrade\r\n", "Connection"), KEY).unwrap();
        check(&response("Connection: keep-alive\r\nConnection: Upgrade\r\n", "Connection"), KEY).unwrap();
    }

    #[test]
    // sha1 uses aarch64 SHA intrinsics Miri does not run; no unsafe of ours here
    #[cfg_attr(miri, ignore)]
    fn bad_responses_are_refused() {
        use UpgradeError as E;
        assert_eq!(error(&response("Sec-WebSocket-Extensions: permessage-deflate\r\n", "")), E::Unrequested("Sec-WebSocket-Extensions"));
        assert_eq!(error(&response("Sec-WebSocket-Protocol: chat\r\n", "")), E::Unrequested("Sec-WebSocket-Protocol"));
        assert_eq!(error(&response("", "Sec-WebSocket-Accept")), E::WrongAccept);
        let wrong = format!("Sec-WebSocket-Accept: {}\r\n", accept_key("other"));
        assert_eq!(error(&response(&wrong, "Sec-WebSocket-Accept")), E::WrongAccept);
        let forbidden = String::from_utf8(response("", "")).unwrap().replace("101 Switching Protocols", "403 Forbidden");
        assert_eq!(error(forbidden.as_bytes()), E::Status(Some(403)));
        assert_eq!(error(&response("", "Upgrade")), E::NoUpgradeWebsocket);
        assert_eq!(error(&response("", "Connection")), E::NoConnectionUpgrade);
        assert_eq!(error(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: web"), E::Incomplete);
    }

    #[test]
    fn host_header_names_the_port_unless_the_default() {
        assert_eq!(host_header("stream.example", 443, 443), "stream.example");
        assert_eq!(host_header("stream.example", 9443, 443), "stream.example:9443");
        assert_eq!(host_header("stream.example", 80, 80), "stream.example");
        assert_eq!(host_header("stream.example", 443, 80), "stream.example:443");
    }

    #[test]
    fn request_carries_the_key_and_host() {
        let (request, key) = request("stream.example", 9443, 443, "/ws", [0; 16]);
        assert_eq!(key, "AAAAAAAAAAAAAAAAAAAAAA==");
        let mut headers = [httparse::EMPTY_HEADER; 8];
        let mut parsed = httparse::Request::new(&mut headers);
        assert!(parsed.parse(request.as_bytes()).unwrap().is_complete());
        assert_eq!((parsed.method, parsed.path, parsed.version), (Some("GET"), Some("/ws"), Some(1)));
        assert_eq!(single(parsed.headers, "Host"), Ok(Some(&b"stream.example:9443"[..])));
        assert_eq!(single(parsed.headers, "Sec-WebSocket-Key"), Ok(Some(key.as_bytes())));
        assert!(single(parsed.headers, "Upgrade").unwrap().unwrap().eq_ignore_ascii_case(b"websocket"));
        assert!(connection_upgrade(parsed.headers));
        assert_eq!(single(parsed.headers, "Sec-WebSocket-Version"), Ok(Some(&b"13"[..])));
    }

    /// The head is found across runs cut anywhere, even inside the blank line; the bytes after
    /// it are not taken.
    #[test]
    // sha1 (in the response) uses aarch64 SHA intrinsics Miri does not run; a sweep anyway
    #[cfg_attr(miri, ignore)]
    fn read_head_stops_at_the_blank_line_across_runs() {
        let mut stream = response("", "");
        let head_len = stream.len();
        stream.extend_from_slice(b"\x81\x02hi");
        for cut in 1..stream.len() {
            let mut head = Vec::new();
            let (first, done) = read_head(&mut head, &stream[..cut]).unwrap();
            let taken = if done {
                first
            } else {
                let (second, done) = read_head(&mut head, &stream[cut..]).unwrap();
                assert!(done, "cut {cut}");
                first + second
            };
            assert_eq!(taken, head_len, "cut {cut}");
            assert_eq!(head, stream[..head_len], "cut {cut}");
        }
        let mut head = Vec::new();
        assert!(read_head(&mut head, &[b'x'; MAX_HEAD + 1]).is_err());
    }

    /// A complete head is held to `MAX_HEAD` too, in one run or across two: exactly
    /// `MAX_HEAD` bytes pass, one more is refused. (Before the fix only an unterminated head
    /// was checked, so the over-limit cases passed.)
    #[test]
    fn complete_head_over_the_limit_is_refused() {
        let head_of = |len: usize| {
            let mut h = b"GET / HTTP/1.1\r\nX: ".to_vec();
            h.resize(len - 4, b'a');
            h.extend_from_slice(b"\r\n\r\n");
            h
        };
        for (len, ok) in [(MAX_HEAD, true), (MAX_HEAD + 1, false)] {
            let stream = [head_of(len), b"\x81\x02hi".to_vec()].concat();
            let mut head = Vec::new();
            match read_head(&mut head, &stream) {
                Ok((taken, done)) => assert!(ok && done && taken == len, "{len}"),
                Err(e) => assert!(!ok && e == UpgradeError::HeadTooBig, "{len}: {e:?}"),
            }
            let mut head = Vec::new();
            let cut = len - 10;
            assert_eq!(read_head(&mut head, &stream[..cut]), Ok((cut, false)));
            let second = read_head(&mut head, &stream[cut..]);
            assert_eq!(second.is_ok(), ok, "{len} across runs: {second:?}");
        }
    }

    /// Our own request is accepted, and the 101 answers its key (RFC 6455 §1.3 example).
    #[test]
    #[cfg_attr(miri, ignore)]
    fn accept_answers_a_valid_request() {
        let req = "GET /chat HTTP/1.1\r\nHost: server.example.com\r\nUpgrade: websocket\r\n\
                   Connection: keep-alive, Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
                   Sec-WebSocket-Version: 13\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\r\n";
        let response = accept(req.as_bytes()).unwrap();
        let mut headers = [httparse::EMPTY_HEADER; 8];
        let mut parsed = httparse::Response::new(&mut headers);
        assert!(parsed.parse(response.as_bytes()).unwrap().is_complete());
        assert_eq!((parsed.version, parsed.code), (Some(1), Some(101)));
        assert_eq!(
            single(parsed.headers, "Sec-WebSocket-Accept"),
            Ok(Some(&b"s3pPLMBiTxaQ9kYGzzhZRbK+xOo="[..]))
        );
        // and it passes the client's own check, without an extension selected
        check(response.as_bytes(), KEY).unwrap();
        let (ours, key) = request("h", 80, 80, "/", [7; 16]);
        check(accept(ours.as_bytes()).unwrap().as_bytes(), &key).unwrap();
    }

    /// The request every row of `accept_checks_the_request` edits.
    const GOOD: &str = "GET / HTTP/1.1\r\nHost: h\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
                        Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";

    /// Each request is `GOOD` with one edit (`from` replaced by `to`), and `accept`'s verdict.
    #[test]
    // sha1 (on the accepted rows) uses aarch64 SHA intrinsics Miri does not run
    #[cfg_attr(miri, ignore)]
    fn accept_checks_the_request() {
        use UpgradeError as E;
        let rows: [(&str, &str, Result<(), E>); 15] = [
            ("", "", Ok(())),
            // RFC 9110 §5.2: repeated Connection fields are one list
            ("Connection: Upgrade\r\n", "Connection: keep-alive\r\nConnection: Upgrade\r\n", Ok(())),
            ("Connection: Upgrade", "Connection: keep-alive, upgrade", Ok(())),
            ("Connection: Upgrade", "Connection: keep-alive", Err(E::NoConnectionUpgrade)),
            ("Connection: Upgrade\r\n", "", Err(E::NoConnectionUpgrade)),
            ("Upgrade: websocket\r\n", "", Err(E::NoUpgradeWebsocket)),
            ("HTTP/1.1", "HTTP/1.0", Err(E::NotHttp11)),
            ("Host: h\r\n", "", Err(E::NoHost)),
            ("Version: 13", "Version: 8", Err(E::Version)),
            ("Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n", "", Err(E::NoKey)),
            ("dGhlIHNhbXBsZSBub25jZQ==", "k", Err(E::BadKey)),
            ("dGhlIHNhbXBsZSBub25jZQ==", "", Err(E::BadKey)),
            // base64 of 15 and of 17 bytes
            ("dGhlIHNhbXBsZSBub25jZQ==", "AAAAAAAAAAAAAAAAAAAA", Err(E::BadKey)),
            ("dGhlIHNhbXBsZSBub25jZQ==", "AAAAAAAAAAAAAAAAAAAAAAA=", Err(E::BadKey)),
            ("GET", "POST", Err(E::Method(Some("POST".into())))),
        ];
        for (from, to, want) in rows {
            let request = GOOD.replacen(from, to, 1);
            assert_eq!(accept(request.as_bytes()).map(drop), want, "{request:?}");
        }
        assert_eq!(accept(b"GET / HTTP/1.1\r\nUpgr").unwrap_err(), E::Incomplete);
    }

    /// A second Sec-WebSocket-Key in a request, or a second Sec-WebSocket-Accept in a response,
    /// refuses the upgrade, even when both copies carry the right value.
    #[test]
    // sha1 uses aarch64 SHA intrinsics Miri does not run; no unsafe of ours here
    #[cfg_attr(miri, ignore)]
    fn upgrade_rejects_duplicate_singletons() {
        let key = "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n";
        let request = GOOD.replacen(key, &key.repeat(2), 1);
        assert_eq!(accept(request.as_bytes()), Err(UpgradeError::Duplicate("Sec-WebSocket-Key")));
        let accept_line = format!("sec-websocket-accept: {}\r\n", accept_key(KEY));
        assert_eq!(error(&response(&accept_line, "")), UpgradeError::Duplicate("Sec-WebSocket-Accept"));
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn upgrade_accepts_up_to_64_headers_and_ows() {
        let extra: String = (0..40).map(|i| format!("X-Extra-{i}: value\r\n")).collect();
        check(&response(&extra, ""), KEY).unwrap();

        let padded_resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\n\
             Upgrade:  websocket \t\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Accept: \t{}  \r\n\r\n",
            accept_key(KEY)
        );
        check(padded_resp.as_bytes(), KEY).unwrap();

        let padded_req = format!(
            "GET / HTTP/1.1\r\n\
             Host: h\r\n\
             Upgrade: \twebsocket  \r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Key: {KEY} \r\n\
             Sec-WebSocket-Version:  13 \t\r\n\
             {extra}\r\n"
        );
        accept(padded_req.as_bytes()).unwrap();
    }

    #[test]
    fn request_with_headers_appends_custom_headers_and_rejects_bad_ones() {
        let extra = [
            ("Authorization", "Bearer tok_123"),
            ("X-API-Key", "k_abc"),
            ("Origin", "https://example.test"),
        ];
        let (req, key) = request_with_headers("stream.example", 443, 443, "/ws", [1; 16], &extra).unwrap();
        let mut headers = [httparse::EMPTY_HEADER; 16];
        let mut parsed = httparse::Request::new(&mut headers);
        assert!(parsed.parse(req.as_bytes()).unwrap().is_complete());
        assert_eq!(single(parsed.headers, "Host"), Ok(Some(&b"stream.example"[..])));
        assert_eq!(single(parsed.headers, "Sec-WebSocket-Key"), Ok(Some(key.as_bytes())));
        assert_eq!(single(parsed.headers, "Authorization"), Ok(Some(&b"Bearer tok_123"[..])));
        assert_eq!(single(parsed.headers, "X-API-Key"), Ok(Some(&b"k_abc"[..])));
        assert_eq!(single(parsed.headers, "Origin"), Ok(Some(&b"https://example.test"[..])));

        for bad in [
            ("", "v"),
            ("Bad Name", "v"),
            ("Bad:Name", "v"),
            ("Bad\r\nName", "v"),
            ("X-Test", "ok\r\nInjected: yes"),
            ("X-Test", "ok\nInjected: yes"),
            ("X-Test", "ok\0nul"),
            ("X-Test", "ok\x01ctl"),
            ("X-Test", "ok\x7fdel"),
            ("Host", "evil.example"),
            ("Sec-WebSocket-Key", "AAAAAAAAAAAAAAAAAAAAAA=="),
            ("Sec-WebSocket-Accept", "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="),
            ("sec-websocket-extensions", "permessage-deflate"),
            ("Sec-WebSocket-Protocol", "chat"),
        ] {
            let err = request_with_headers("h", 443, 443, "/", [0; 16], &[bad]).unwrap_err();
            assert!(matches!(err, UpgradeError::Malformed(_)), "expected Malformed for {bad:?}, got {err:?}");
        }
    }

    #[test]
    fn connect_options_builder_configures_limits_and_headers() {
        let limits = crate::Limits { max_message: 1024, max_send: 512 };
        let opts = ConnectOptions::new()
            .limits(limits)
            .header("Authorization", "Bearer tok")
            .headers([("X-API-Key", "k1"), ("Origin", "https://ex.test")]);
        assert_eq!(opts.limits, limits);
        assert_eq!(
            opts.extra_headers(),
            &[
                ("Authorization".to_owned(), "Bearer tok".to_owned()),
                ("X-API-Key".to_owned(), "k1".to_owned()),
                ("Origin".to_owned(), "https://ex.test".to_owned()),
            ]
        );
    }
}
