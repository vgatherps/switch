WebSocket over a TCP stream, as a client of `wss://` and `ws://` servers and as a `ws://` server.

Each function in [`net`] takes a connected or accepted [`TcpStream`](crate::net::TcpStream), runs the upgrade, and returns a connection with `recv`, `send` and `close`.

- [`net::connect`] / [`net::wss_connect_with`] / [`net::connect_with_headers`]: a `wss://` client connection, a [`net::Wss`]. TLS 1.3 comes from [`switch::tls`](crate::tls).
- [`net::connect_ws`] / [`net::ws_connect_with`] / [`net::connect_ws_with_headers`]: a `ws://` client connection, a [`net::Ws`].
- [`ConnectOptions`]: builder for [`Limits`] and custom RFC 9110-validated HTTP Upgrade request headers (`Authorization`, `X-API-Key`, `Origin`).
- [`net::accept_ws`]: the server side of `ws://`, also a [`net::Ws`].
- [`Message`]: one borrowed received message, text or binary. Non-blocking `try_recv` and `poll_control` let send-heavy tasks answer Ping/Close frames without blocking on `recv`.
- [`OwnedMessage`] and [`Payload`]: an owned (`'static`) received message from `recv_owned`, zero-copy (`Payload::Frame`) for single-frame payloads.
- [`net::WssSender`] and [`net::WsSender`]: send handles lent alongside a message by `recv_with_sender`.
- [`Kind`]: text or binary, for `send` (or use `send_text` / `send_binary`).
- [`Limits`]: the largest message accepted and sent.
- [`net::Error`]: what can fail, during the upgrade and afterwards.

```rust,no_run
use switch::net::{NetHandle, TcpStream};
use switch::ws::net::{accept_ws, Error};
use switch::ws::Limits;

const LIMITS: Limits = Limits { max_message: 64 * 1024, max_send: 64 * 1024 };

/// Serves one accepted connection: sends every message back.
async fn echo(handle: &NetHandle, stream: TcpStream) -> Result<(), Error> {
    let mut ws = accept_ws(handle, stream, LIMITS).await?;
    while let Some((message, mut sender)) = ws.recv_with_sender().await? {
        sender.send(message.kind(), message.bytes()).await?;
    }
    Ok(())
}
```

[WebSocket](crate::guide::websocket) covers connecting, messages, closing and failures. [A complete program](crate::guide::feed) is a `wss://` client from its first line to its last.
