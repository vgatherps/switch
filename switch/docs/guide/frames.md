# Frames

Sockets send and receive frames, which are handles to the packet buffers the network card itself uses. A program that owns its card receives zero-copy and can send zero-copy.

An [`OwnedFrame`](crate::net::OwnedFrame) has one holder and can be written. An [`ImmutableFrame`](crate::net::ImmutableFrame) is read-only and reference-counted. The buffer goes back to its pool when the last handle to it is dropped.

## Sending

```rust
use switch::net::{ImmutableFrame, NetHandle};

/// A frame holding `bytes`, ready to send.
async fn filled(handle: &NetHandle, bytes: &[u8]) -> ImmutableFrame {
    let mut frame = handle.tx_frame().await;
    frame.as_mut()[..bytes.len()].copy_from_slice(bytes);
    frame.truncate(bytes.len());
    frame.freeze()
}
```

[`tx_frame`](crate::net::NetHandle::tx_frame) gives a blank frame of the largest size, which is the config file's `mtu` less 28 bytes. The `bytes` here must fit in one frame. The caller splits longer TCP data across frames ([TCP streams](crate::guide::tcp)), and one UDP `send` is one frame and one datagram. When sending on TCP, await `tx.room(len)` before taking a `tx_frame()` so a waiting task does not hold a TX pool buffer.

The frames come from a pool of fixed size that all sockets share, sized by `frame_share` in [`Sizing`](crate::nic::Sizing). When the pool is empty, `tx_frame().await` waits until a frame comes back.

`try_send` on TCP and `send` on UDP take the `ImmutableFrame` and return at once. A call that fails returns the same frame with the error.

A frame can be sent in place, without a copy. Keep TX frames at their original start (shorten with `truncate`, do not front-slice with `advance` or `slice(n..)`), because packet headroom precedes the buffer start. [`TcpTx::try_send`](crate::net::TcpTx::try_send) and [`UdpTx::send`](crate::net::UdpTx::send) list the cases in which a frame is copied instead.

## Receiving

TCP data arrives as a [`TcpFrame`](crate::net::TcpFrame) and a UDP datagram as a [`Datagram`](crate::net::Datagram). Both give the bytes with `payload()`:

```rust
use switch::net::{Datagram, TcpFrame};

fn show(frame: &TcpFrame, datagram: &Datagram) {
    println!("{} bytes of the stream", frame.payload().len());
    println!("{} bytes from {}", datagram.payload().len(), datagram.src());
}
```

`rx_timestamp()` is the card's hardware timestamp for the packet, or 0 when there is none; `docs/operations/offloads.md` in the repository shows how to turn timestamps on and what unit they are in.

## Slicing and sharing received frames

Received frames can be narrowed or split in place without copying.

- [`TcpFrame`](crate::net::TcpFrame) and [`Datagram`](crate::net::Datagram) support `advance(cnt)`, `truncate(len)`, and `slice(range)` directly, as well as `into_frame()` to unwrap the underlying [`OwnedFrame`](crate::net::OwnedFrame).
- [`OwnedFrame`](crate::net::OwnedFrame) supports `advance(cnt)`, `truncate(len)`, `slice(range)`, and `freeze()` (turning it into an [`ImmutableFrame`](crate::net::ImmutableFrame)).
- [`ImmutableFrame`](crate::net::ImmutableFrame) supports `advance(cnt)`, `truncate(len)`, `slice(range)`, `split_to(at)`, `split_off(at)`, `slice_ref(subset)`, `is_unique()`, and `try_own()`.

```rust
use switch::net::{ImmutableFrame, TcpFrame};

/// Strips a 4-byte framing header and splits the payload into two zero-copy views.
fn split_record(mut tcp_frame: TcpFrame, header_len: usize) -> (ImmutableFrame, ImmutableFrame) {
    tcp_frame.advance(4);
    let mut shared = tcp_frame.into_frame().freeze();
    assert!(shared.is_unique());
    let head = shared.split_to(header_len);
    let tail = shared.slice_ref(&shared[..]);
    (head, tail)
}
```

`split_to`, `split_off`, and `slice_ref` increment the frame's reference count without copying bytes. `is_unique()` returns `true` once only one handle to the underlying buffer remains, at which point `try_own()` can reclaim an `OwnedFrame`.

## What holding a frame costs

A held frame — or any slice cloned or split from it — keeps the underlying packet buffer from returning to the card, and the pools are fixed when the card is opened. Copy out data that must be kept long-term. Every frame must be dropped before the card is closed ([Shutting down](crate::guide::shutdown)).

Next: [TCP streams](crate::guide::tcp).
