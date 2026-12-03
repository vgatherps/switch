use std::fmt;

use smoltcp::iface::{DropQueue, SocketHandle};

/// Names one TCP socket in the [`Stack`](crate::Stack) that made it.
///
/// Pass `&handle` to the Stack's methods; using it on another Stack panics with
/// "TCP handle belongs to another Stack". It is not `Clone` and not `Send`.
/// [`Stack::remove_tcp`](crate::Stack::remove_tcp) consumes it and removes the socket at
/// once. Dropping it closes the socket like Linux `close()`: unread in-order data causes a
/// reset, otherwise a FIN; see [`Stack::close`](crate::Stack::close) for the full table.
/// A handle may outlive its Stack; dropping it afterwards does nothing.
pub struct TcpHandle {
    pub(crate) raw: SocketHandle,
    queue: Option<DropQueue>,
}

impl TcpHandle {
    pub(crate) fn new(raw: SocketHandle, queue: DropQueue) -> Self {
        Self {
            raw,
            queue: Some(queue),
        }
    }

    pub(crate) fn belongs_to(&self, queue: &DropQueue) -> bool {
        self.queue.as_ref().is_some_and(|q| q.same(queue))
    }

    pub(crate) fn into_raw(mut self) -> SocketHandle {
        self.queue = None;
        self.raw
    }
}

impl fmt::Debug for TcpHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.raw, f)
    }
}

/// Displays the socket slot index.
impl fmt::Display for TcpHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.raw, f)
    }
}

impl Drop for TcpHandle {
    fn drop(&mut self) {
        if let Some(queue) = self.queue.take() {
            queue.push_tcp(self.raw);
        }
    }
}

/// Names one UDP socket (one bound local port) in the [`Stack`](crate::Stack) that made it.
///
/// Pass `&handle` to the Stack's methods; using it on another Stack panics with
/// "UDP handle belongs to another Stack". It is not `Clone` and not `Send`.
/// [`Stack::remove_udp`](crate::Stack::remove_udp) consumes it and removes the socket at
/// once. Dropping it does the same at the start of the Stack's next `turn`, `receive`,
/// `send`, `add_tcp` or `add_udp`, freeing the port binding. Datagrams the application
/// holds stay valid and keep their packet buffers until dropped.
pub struct UdpHandle {
    pub(crate) raw: smoltcp::iface::UdpHandle,
    queue: Option<DropQueue>,
}

impl UdpHandle {
    pub(crate) fn new(raw: smoltcp::iface::UdpHandle, queue: DropQueue) -> Self {
        Self {
            raw,
            queue: Some(queue),
        }
    }

    pub(crate) fn belongs_to(&self, queue: &DropQueue) -> bool {
        self.queue.as_ref().is_some_and(|q| q.same(queue))
    }

    pub(crate) fn into_raw(mut self) -> smoltcp::iface::UdpHandle {
        self.queue = None;
        self.raw
    }
}

impl fmt::Debug for UdpHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.raw, f)
    }
}

impl Drop for UdpHandle {
    fn drop(&mut self) {
        if let Some(queue) = self.queue.take() {
            queue.push_udp(self.raw);
        }
    }
}
