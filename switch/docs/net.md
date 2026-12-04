TCP and UDP sockets for tasks, and the loop that moves their packets.

The loop owns a [`Net`] and calls [`round`] on it to receive packets, run tasks and send what they queued. Tasks hold a [`NetHandle`], which opens sockets and hands out the frames they send.

- [`Net`]: the network as the loop sees it. Made with [`Net::new`] (using [`NetConfig::default`]) from an opened card, or [`Net::remote`] (using [`RemoteConfig::default`] or [`RemoteConfig::for_tcp`]) from a session with the sharing daemon; tear either down with [`Net::close`].
- [`round`] and [`Clock`]: one trip through the loop, and the monotonic clock that produces matching stack `Instant`s and nanosecond ticks.
- [`NetHandle`]: `tcp_connect` (`local.port == 0` picks an unused ephemeral port automatically), `tcp_listen`, `udp_bind`, `tx_frame`, and non-blocking `try_tx_frame`, for tasks.
- [`TcpListener`]: a listening TCP port; `accept` returns its connections.
- [`TcpStream`], with its halves [`TcpRx`] and [`TcpTx`]: an open TCP connection.
- [`UdpSocket`], with [`UdpRx`] and [`UdpTx`]: a bound UDP port.
- [`OwnedFrame`] and [`ImmutableFrame`]: the packet buffers data is sent and received in.
- [`within`] and [`first`]: a time limit on a wait, and stopping a wait when something else finishes.
- [`Error`]: every way a socket call can fail.

```rust
use switch::net::{Error, NetHandle, TcpTx};

/// Sends `line`, which must fit in one frame, on an open connection.
async fn send_line(handle: &NetHandle, tx: &mut TcpTx, line: &[u8]) -> Result<(), Error> {
    tx.room(line.len()).await?;
    let mut frame = handle.tx_frame().await;
    frame.as_mut()[..line.len()].copy_from_slice(line);
    frame.truncate(line.len());
    let mut frame = frame.freeze();
    loop {
        match tx.try_send(frame) {
            Ok(()) => return Ok(()),
            Err((returned, Error::Full)) => {
                frame = returned;
                tx.room(frame.len()).await?;
            }
            Err((_returned, error)) => return Err(error),
        }
    }
}
```

The guide teaches this module from [Your first network program](crate::guide::first_connection) through [Shutting down](crate::guide::shutdown); start with [The drive loop](crate::guide::drive_loop) and [Opening sockets](crate::guide::sockets).
