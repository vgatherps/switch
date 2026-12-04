//! Transport for sharing a card through the daemon. `Session` owns socket slots and generations.

use std::alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error};
use std::cell::Cell;
use std::collections::VecDeque;
use std::mem::align_of;
use std::net::SocketAddrV4;
use std::num::{NonZeroU16, NonZeroU64};
use std::ptr::NonNull;
use std::rc::Rc;
use std::task::Context;

use switch_junction::control::{self, Event, RejectCode, SocketId};
use switch_junction::rx::PacketMeta;
use switch_junction::session::{Lost, OpenError, SendError, Session};
use dpdk_smoltcp::smoltcp::wire::IpAddress;

use crate::{Datagram, Error, ImmutableFrame, Interest, IpEndpoint, IpListenEndpoint, OwnedFrame,
    RemoteConfig, RX, Sent, StoredWaker, TX, TcpFrame, Turn, UdpConfig, UdpSocketStats, tcp};

struct Entry {
    id: SocketId,
    halves: u8,
    parked: [Option<(StoredWaker, Interest)>; 2],
    opened: Option<Result<Option<usize>, Error>>,
    packets: VecDeque<(PacketMeta, OwnedFrame)>,
    room_queued: bool,
    rx_wake_queued: bool,
    fin: bool,
    closed: bool,
    reset: bool,
    shut: bool,
    delivered: bool,
}

impl Entry {
    fn new(id: SocketId) -> Self {
        Self {
            id,
            halves: 0,
            parked: [None; 2],
            opened: None,
            packets: VecDeque::new(),
            room_queued: false,
            rx_wake_queued: false,
            fin: false,
            closed: false,
            reset: false,
            shut: false,
            delivered: false,
        }
    }
}

pub(super) struct Remote {
    pub session: Session,
    entries: Vec<Entry>,
    by_slot: Vec<Option<u32>>,
    free: Vec<u32>,
    pool: Rc<FramePool>,
    next_waiter_id: u64,
    frame_waiters: VecDeque<(NonZeroU64, StoredWaker)>,
    room_waiters: Vec<u32>,
    rx_wakes: Vec<u32>,
    lost: bool,
    full: bool,
    sent: usize,
    next_ephemeral: u16,
}

impl Remote {
    pub fn new(session: Session, config: RemoteConfig) -> Self {
        let slots = session.max_sockets();
        let pool = FramePool::new(config.tx_frames, session.frame_capacity());
        let seed = (std::process::id() as u16).wrapping_mul(251) % (crate::EPHEMERAL_COUNT as u16);
        Self {
            session,
            entries: (0..slots).map(|_| Entry::new(SocketId { slot: 0, generation: 0 })).collect(),
            by_slot: vec![None; slots],
            free: (0..slots as u32).rev().collect(),
            pool,
            next_waiter_id: 0,
            frame_waiters: VecDeque::with_capacity(slots),
            room_waiters: Vec::new(),
            rx_wakes: Vec::new(),
            lost: false,
            full: false,
            sent: 0,
            next_ephemeral: crate::EPHEMERAL_START + seed,
        }
    }

    fn alloc_ephemeral(&mut self) -> u16 {
        let port = self.next_ephemeral;
        self.next_ephemeral = if port == u16::MAX { crate::EPHEMERAL_START } else { port + 1 };
        port
    }

    pub fn frame_capacity(&self) -> usize {
        self.session.frame_capacity() as usize
    }

    fn insert(&mut self, id: SocketId) -> u32 {
        let index = self.free.pop().unwrap_or_else(|| {
            self.entries.push(Entry::new(id));
            (self.entries.len() - 1) as u32
        });
        self.by_slot[id.slot as usize] = Some(index);
        let entry = &mut self.entries[index as usize];
        let packets = std::mem::take(&mut entry.packets);
        let room_queued = entry.room_queued;
        let rx_wake_queued = entry.rx_wake_queued;
        *entry = Entry::new(id);
        entry.packets = packets;
        entry.room_queued = room_queued;
        entry.rx_wake_queued = rx_wake_queued;
        entry.halves = 2;
        index
    }

    fn entry(&self, index: u32) -> &Entry {
        &self.entries[index as usize]
    }

    fn entry_mut(&mut self, index: u32) -> &mut Entry {
        &mut self.entries[index as usize]
    }

    pub fn connect(&mut self, config: tcp::Config, remote: IpEndpoint, mut local: IpListenEndpoint) -> Result<u32, Error> {
        if self.lost { return Err(Error::HostLost); }
        if local.port == 0 {
            local.port = self.alloc_ephemeral();
        }
        let id = self.session.connect_tcp(tcp_config(config)?, endpoint(remote), listen(local)).map_err(open_error)?;
        Ok(self.insert(id))
    }

    pub fn accept(&mut self, config: tcp::Config, local: IpListenEndpoint) -> Result<u32, Error> {
        if self.lost { return Err(Error::HostLost); }
        let id = self.session.listen_tcp(tcp_config(config)?, listen(local)).map_err(open_error)?;
        Ok(self.insert(id))
    }

    pub fn bind(&mut self, config: UdpConfig) -> Result<u32, Error> {
        if self.lost { return Err(Error::HostLost); }
        let config = control::UdpConfig {
            local: control::ListenEndpoint { addr: config.local_addr, port: config.port },
            rx_queue: config.rx_queue.try_into().map_err(|_| Error::InvalidConfig)?,
            tx_checksum: config.tx_checksum,
            broadcast: config.broadcast,
        };
        let id = self.session.bind_udp(config).map_err(open_error)?;
        Ok(self.insert(id))
    }

    pub fn opened(&self, index: u32, accepting: bool) -> Option<Result<Option<usize>, Error>> {
        if self.lost { return Some(Err(Error::HostLost)); }
        let entry = self.entry(index);
        if let Some(Err(error)) = entry.opened { return Some(Err(error)); }
        if entry.closed {
            Some(if accepting {
                Ok(None)
            } else {
                Err(if entry.reset { Error::Refused } else { Error::Closed })
            })
        } else {
            entry.opened
        }
    }

    pub fn bound(&self, index: u32) -> Option<Result<(), Error>> {
        self.opened(index, false).map(|result| result.map(|_| ()))
    }

    pub fn park_waker(&mut self, index: u32, interest: Interest, waker: StoredWaker) {
        let entry = self.entry_mut(index);
        entry.parked[interest.side()] = Some((waker, interest));
        if matches!(interest, Interest::TcpRoom(_)) && !entry.room_queued {
            entry.room_queued = true;
            self.room_waiters.push(index);
        }
    }

    pub fn park(&mut self, index: u32, interest: Interest, cx: &Context<'_>) {
        self.park_waker(index, interest, StoredWaker::new(cx));
    }

    pub fn unpark(&mut self, index: u32, side: usize) {
        self.entry_mut(index).parked[side] = None;
    }

    pub fn release(&mut self, index: u32, side: usize) {
        let entry = self.entry_mut(index);
        entry.parked[side] = None;
        entry.halves -= 1;
        if entry.halves == 0 {
            self.drain_packets();
            let entry = &self.entries[index as usize];
            self.free.push(index);
            let registered = self.by_slot[entry.id.slot as usize] == Some(index);
            if registered {
                self.by_slot[entry.id.slot as usize] = None;
            }
            if !self.lost && registered {
                // Data published after this drain can still race the host applying Close.
                self.session.close(entry.id, !entry.packets.is_empty());
            }
            self.entries[index as usize].packets.clear();
        }
    }

    /// Sends `AbortTcp`, which the daemon applies at once, and unregisters the socket, so
    /// `release` sends no `Close`. A rejected open has nothing to abort.
    pub fn abort(&mut self, index: u32) {
        let id = self.entry(index).id;
        if self.by_slot[id.slot as usize] != Some(index) {
            return;
        }
        self.by_slot[id.slot as usize] = None;
        if !self.lost {
            self.session.abort(id);
        }
    }

    fn drain_packets(&mut self) {
        let entries = &mut self.entries;
        let by_slot = &self.by_slot;
        let rx_wakes = &mut self.rx_wakes;
        self.session.poll_packets(|id, meta, frame| {
            if let Some(index) = route_packet(entries, by_slot, id, meta, frame) {
                let entry = &mut entries[index as usize];
                if entry.parked[RX].is_some() && !entry.rx_wake_queued {
                    entry.rx_wake_queued = true;
                    rx_wakes.push(index);
                }
            }
        });
    }

    pub fn receive(&mut self) -> Result<Turn, Lost> {
        let mut events = 0;
        let mut packets = 0;
        let was_lost = self.lost;
        let result = if self.lost {
            Err(Lost::Disconnected)
        } else {
            let entries = &mut self.entries;
            let by_slot = &mut self.by_slot;
            let result = self.session.poll_events(|id, event| {
                events += 1;
                let Some(index) = by_slot[id.slot as usize] else { return };
                let entry = &mut entries[index as usize];
                if entry.id != id { return; }
                match event {
                    Event::Connected { mss } => entry.opened = Some(Ok(Some(usize::from(mss)))),
                    Event::Bound => entry.opened = Some(Ok(None)),
                    Event::Rejected(code) => {
                        entry.opened = Some(Err(reject(code)));
                        entry.closed = true;
                        by_slot[id.slot as usize] = None;
                    }
                    Event::PeerFin => entry.fin = true,
                    Event::Delivered => entry.delivered = true,
                    Event::Closed { reset_by_peer } => {
                        entry.closed = true;
                        entry.reset |= reset_by_peer;
                    }
                    Event::Freed => return,
                }
                wake_entry(entry, false);
            });
            self.session.poll_packets(|id, meta, frame| {
                if let Some(index) = route_packet(entries, by_slot, id, meta, frame) {
                    packets += 1;
                    wake_entry(&mut entries[index as usize], false);
                }
            });
            result
        };
        if !was_lost && result.is_err() {
            self.lost = true;
            for entry in &mut self.entries {
                wake_entry(entry, true);
            }
        }
        if !self.rx_wakes.is_empty() {
            let lost = self.lost;
            for index in self.rx_wakes.drain(..) {
                let entry = &mut self.entries[index as usize];
                entry.rx_wake_queued = false;
                wake_entry(entry, lost);
            }
        }
        self.full = false;
        if !self.room_waiters.is_empty() {
            for index in self.room_waiters.drain(..) {
                let entry = &mut self.entries[index as usize];
                entry.room_queued = false;
                if entry.halves != 0
                    && matches!(entry.parked[TX], Some((_, Interest::TcpRoom(_))))
                {
                    let (waker, _) = entry.parked[TX].take().unwrap();
                    waker.wake();
                }
            }
        }
        if !self.frame_waiters.is_empty() {
            let free = self.pool.free_count().min(self.frame_waiters.len());
            for (_, waker) in self.frame_waiters.drain(..free) {
                waker.wake();
            }
        }
        result.map(|()| Turn {
            rx_received: packets,
            rx_rejected: 0,
            rx_processed: events + packets,
            rx_staged: 0,
            tx_accepted: 0,
            tx_pending: 0,
        })
    }

    pub fn send(&mut self) -> Result<Sent, Lost> {
        if self.lost { return Err(Lost::Disconnected); }
        Ok(Sent { tx_accepted: std::mem::take(&mut self.sent), tx_pending: 0 })
    }

    pub fn recv(&mut self, index: u32) -> Option<Result<TcpFrame, Error>> {
        let lost = self.lost;
        let entry = self.entry_mut(index);
        if let Some((meta, frame)) = entry.packets.pop_front() {
            return Some(Ok(TcpFrame { frame, rx_timestamp: meta.rx_timestamp }));
        }
        if lost || entry.reset { Some(Err(Error::InvalidState)) }
        else if entry.fin { Some(Err(Error::Finished)) }
        else if entry.closed { Some(Err(Error::InvalidState)) } else { None }
    }

    pub fn recv_udp(&mut self, index: u32) -> Option<Datagram> {
        self.entry_mut(index).packets.pop_front().map(|(meta, frame)| Datagram {
            frame,
            src: IpEndpoint::new(crate::Ipv4Address::from(meta.src_addr).into(), meta.src_port),
            dst_addr: crate::Ipv4Address::from(meta.dst_addr),
            rx_timestamp: meta.rx_timestamp,
        })
    }

    pub fn send_capacity(&self) -> usize { self.session.max_record() - 16 }

    pub fn room(&self, index: u32, len: usize) -> Option<Result<(), Error>> {
        if len > self.send_capacity() { Some(Err(Error::TooLarge)) }
        else if self.lost || self.entry(index).closed || self.entry(index).shut { Some(Err(Error::InvalidState)) }
        else if self.full { None } else { Some(Ok(())) }
    }

    pub fn send_tcp(&mut self, index: u32, frame: ImmutableFrame) -> Result<(), (ImmutableFrame, Error)> {
        if frame.ctx() != Rc::as_ptr(&self.pool).cast_mut().cast() { return Err((frame, Error::Foreign)); }
        let entry = self.entry(index);
        if self.lost || entry.closed || entry.shut { return Err((frame, Error::InvalidState)); }
        if frame.is_empty() { return Err((frame, Error::Empty)); }
        let result = self.session.send_tcp(entry.id, &frame);
        self.sent(result, frame)
    }

    pub fn send_udp(&mut self, index: u32, to: Option<IpEndpoint>, frame: ImmutableFrame) -> Result<(), (ImmutableFrame, Error)> {
        if frame.ctx() != Rc::as_ptr(&self.pool).cast_mut().cast() { return Err((frame, Error::Foreign)); }
        let entry = self.entry(index);
        if self.lost || entry.closed { return Err((frame, Error::InvalidState)); }
        let Some(to) = to else { return Err((frame, Error::NoDestination)); };
        let result = self.session.send_udp(entry.id, endpoint(to), &frame);
        self.sent(result, frame)
    }

    fn sent(&mut self, result: Result<(), SendError>, frame: ImmutableFrame) -> Result<(), (ImmutableFrame, Error)> {
        match result {
            Ok(()) => { self.sent += 1; Ok(()) }
            Err(error) => {
                let error = match error {
                    SendError::Full => { self.full = true; Error::Full }
                    SendError::TooLarge => Error::TooLarge,
                    SendError::NotOpen => Error::InvalidState,
                };
                Err((frame, error))
            }
        }
    }

    pub fn shutdown(&mut self, index: u32) {
        let entry = self.entry_mut(index);
        if entry.shut || entry.closed { return; }
        entry.shut = true;
        let id = entry.id;
        if !self.lost { self.session.shutdown(id); }
    }

    pub fn delivered(&self, index: u32) -> Option<()> {
        (self.lost || self.entry(index).closed || self.entry(index).delivered).then_some(())
    }

    pub fn stats(&self, _index: u32) -> UdpSocketStats { UdpSocketStats::default() }

    #[cfg(feature = "testkit")]
    pub fn reset_by_peer(&self) -> bool {
        self.entries.iter().any(|entry| entry.halves != 0 && entry.reset)
    }

    #[cfg(feature = "testkit")]
    pub fn assert_frames_returned(&mut self) {
        self.session.poll_packets(|_, _, _| {});
        for entry in &mut self.entries {
            entry.packets.clear();
        }
        assert_eq!(self.pool.free_count(), self.pool.count, "remote TX frames outlived the body");
        assert_eq!(self.session.outstanding_rx_frames(), 0, "remote RX frames outlived the body");
    }

    #[cfg(feature = "testkit")]
    pub fn outstanding_rx_frames(&mut self) -> usize {
        self.drain_packets();
        self.session.outstanding_rx_frames()
    }

    pub fn try_tx_frame(&self) -> Option<OwnedFrame> {
        self.pool.take()
    }

    pub fn next_waiter_id(&mut self) -> NonZeroU64 {
        self.next_waiter_id = self.next_waiter_id.wrapping_add(1);
        if self.next_waiter_id == 0 {
            self.next_waiter_id = 1;
        }
        NonZeroU64::new(self.next_waiter_id).unwrap()
    }

    pub fn park_frame_waiter(&mut self, id: NonZeroU64, waker: StoredWaker) {
        if let Some((_, existing)) = self.frame_waiters.iter_mut().find(|(wid, _)| *wid == id) {
            *existing = waker;
        } else {
            self.frame_waiters.push_back((id, waker));
        }
    }

    pub fn unpark_frame_waiter(&mut self, id: NonZeroU64) {
        if let Some(pos) = self.frame_waiters.iter().position(|(wid, _)| *wid == id) {
            self.frame_waiters.remove(pos);
        }
    }
}

fn wake_entry(entry: &mut Entry, lost: bool) {
    if entry.halves == 0 {
        return;
    }
    for side in 0..2 {
        let Some((waker, interest)) = entry.parked[side] else { continue };
        let ready = match interest {
            Interest::Connect | Interest::Accept | Interest::Bind => {
                lost || entry.closed || entry.opened.is_some()
            }
            Interest::TcpRecv => lost || !entry.packets.is_empty() || entry.fin || entry.closed,
            Interest::UdpRecv => !entry.packets.is_empty(),
            Interest::TcpRoom(_) => lost || entry.closed || entry.shut,
            Interest::TcpDelivered => lost || entry.delivered || entry.closed,
        };
        if ready {
            entry.parked[side] = None;
            waker.wake();
        }
    }
}

fn route_packet(
    entries: &mut [Entry],
    by_slot: &[Option<u32>],
    id: SocketId,
    meta: PacketMeta,
    frame: OwnedFrame,
) -> Option<u32> {
    let index = by_slot[id.slot as usize]?;
    let entry = &mut entries[index as usize];
    if entry.id != id { return None; }
    entry.packets.push_back((meta, frame));
    Some(index)
}

fn tcp_config(config: tcp::Config) -> Result<control::TcpConfig, Error> {
    if config.mss_cap == Some(0) { return Err(Error::InvalidConfig); }
    Ok(control::TcpConfig {
        rx_capacity: config.rx_capacity.try_into().map_err(|_| Error::InvalidConfig)?,
        tx_capacity: config.tx_capacity.try_into().map_err(|_| Error::InvalidConfig)?,
        mss_cap: config.mss_cap.and_then(NonZeroU16::new),
    })
}

fn endpoint(endpoint: IpEndpoint) -> SocketAddrV4 {
    let IpAddress::Ipv4(addr) = endpoint.addr;
    SocketAddrV4::new(addr, endpoint.port)
}

fn listen(endpoint: IpListenEndpoint) -> control::ListenEndpoint {
    control::ListenEndpoint {
        addr: endpoint.addr.map(|addr| { let IpAddress::Ipv4(addr) = addr; addr }),
        port: endpoint.port,
    }
}

fn open_error(error: OpenError) -> Error {
    match error { OpenError::NoFreeSlot => Error::SocketsFull, OpenError::Config(_) => Error::InvalidConfig }
}

fn reject(code: RejectCode) -> Error {
    match code {
        RejectCode::TcpSocketsFull | RejectCode::UdpSocketsFull => Error::SocketsFull,
        RejectCode::ConnectAddressInUse | RejectCode::UdpPortInUse => Error::PortInUse,
        RejectCode::ConnectUnaddressable | RejectCode::ListenUnaddressable | RejectCode::UdpUnaddressable => Error::Unaddressable,
        RejectCode::ConnectInvalidState | RejectCode::ListenInvalidState => Error::InvalidState,
    }
}

const EMPTY: u32 = u32::MAX;

struct FramePool {
    /// Contiguous slab of `count` slots, each `stride` bytes (`u32`-aligned).
    /// While free, bytes `0..4` hold the next free slot index (`EMPTY` at tail).
    /// While allocated, bytes `0..2` hold the `u16` frame refcount and `2..2 + capacity`
    /// hold the payload.
    slab: *mut u8,
    layout: Layout,
    stride: usize,
    capacity: u32,
    head: Cell<u32>,
    free: Cell<usize>,
    #[cfg(feature = "testkit")]
    count: usize,
}

impl FramePool {
    fn new(count: usize, capacity: u32) -> Rc<Self> {
        assert!(count > 0, "RemoteConfig::tx_frames must be at least 1");
        assert!(
            u32::try_from(count).is_ok_and(|c| c < EMPTY),
            "RemoteConfig::tx_frames exceeds freelist range"
        );
        assert!(
            capacity <= u32::MAX - 2,
            "frame capacity exceeds switch-frame's count offset range"
        );
        let stride = (2usize + capacity as usize)
            .checked_next_multiple_of(4)
            .expect("frame pool stride overflow");
        let total = count.checked_mul(stride).expect("frame pool size overflows");
        let layout = Layout::from_size_align(total, align_of::<u32>()).expect("frame pool layout");
        // SAFETY: `total > 0` because `count >= 1` and `stride >= 4`.
        let slab = unsafe { alloc_zeroed(layout) };
        if slab.is_null() {
            handle_alloc_error(layout);
        }
        for i in 0..count {
            let next = if i + 1 < count { (i + 1) as u32 } else { EMPTY };
            // SAFETY: slot `i` lies within `slab` and is 4-byte aligned.
            unsafe { slab.add(i * stride).cast::<u32>().write(next) };
        }
        Rc::new(Self {
            slab,
            layout,
            stride,
            capacity,
            head: Cell::new(0),
            free: Cell::new(count),
            #[cfg(feature = "testkit")]
            count,
        })
    }

    fn free_count(&self) -> usize {
        self.free.get()
    }

    fn take(self: &Rc<Self>) -> Option<OwnedFrame> {
        let index = self.head.get();
        if index == EMPTY {
            return None;
        }
        // SAFETY: `index` names an exclusively owned free slot inside `self.slab`.
        unsafe {
            let slot = self.slab.add(index as usize * self.stride);
            let next = slot.cast::<u32>().read();
            self.head.set(next);
            self.free.set(self.free.get() - 1);
            let rc = NonNull::new_unchecked(slot.cast::<u16>());
            rc.as_ptr().write(1);
            Some(OwnedFrame::from_raw_parts(
                rc,
                2,
                self.capacity,
                release_buffer,
                Rc::into_raw(self.clone()).cast_mut().cast(),
            ))
        }
    }
}

impl Drop for FramePool {
    fn drop(&mut self) {
        // SAFETY: every live frame holds an `Rc<FramePool>`, so all slots are free here.
        unsafe { dealloc(self.slab, self.layout) };
    }
}

unsafe extern "C" fn release_buffer(rc: NonNull<u16>, ctx: *mut ()) {
    // SAFETY: `take` transferred one `Rc` and exclusive ownership of this slot to the frame.
    // This runs once on the last handle's drop.
    let pool = unsafe { Rc::from_raw(ctx.cast::<FramePool>()) };
    let offset = rc.as_ptr().addr() - pool.slab.addr();
    debug_assert_eq!(offset % pool.stride, 0);
    let index = (offset / pool.stride) as u32;
    // SAFETY: `offset` is a valid 4-byte aligned slot offset inside `pool.slab`.
    unsafe {
        pool.slab.add(offset).cast::<u32>().write(pool.head.get());
    }
    pool.head.set(index);
    pool.free.set(pool.free.get() + 1);
}

#[cfg(test)]
mod tests {
    use super::*;

    // Mutation reject_wrong_error: map any rejection to another socket error.
    #[test]
    fn every_host_rejection_maps_to_the_local_socket_error() {
        for (code, expected) in [
            (RejectCode::TcpSocketsFull, Error::SocketsFull),
            (RejectCode::ConnectInvalidState, Error::InvalidState),
            (RejectCode::ConnectUnaddressable, Error::Unaddressable),
            (RejectCode::ConnectAddressInUse, Error::PortInUse),
            (RejectCode::ListenInvalidState, Error::InvalidState),
            (RejectCode::ListenUnaddressable, Error::Unaddressable),
            (RejectCode::UdpSocketsFull, Error::SocketsFull),
            (RejectCode::UdpPortInUse, Error::PortInUse),
            (RejectCode::UdpUnaddressable, Error::Unaddressable),
        ] {
            assert_eq!(reject(code), expected, "{code:?}");
        }
    }

    #[test]
    fn slab_frame_pool_allocates_exhausts_and_recycles_out_of_order() {
        let pool = FramePool::new(3, 17);
        assert_eq!(pool.free_count(), 3);
        let mut a = pool.take().unwrap();
        let mut b = pool.take().unwrap();
        let mut c = pool.take().unwrap();
        assert!(pool.take().is_none());
        assert_eq!(pool.free_count(), 0);
        assert_eq!((a.len(), b.len(), c.len()), (17, 17, 17));
        a.fill(0x11);
        b.fill(0x22);
        c.fill(0x33);
        drop(b);
        assert_eq!(pool.free_count(), 1);
        let b2 = pool.take().unwrap();
        assert_eq!(pool.free_count(), 0);
        assert_eq!(&*a, &[0x11; 17]);
        assert_eq!(&*c, &[0x33; 17]);
        drop((a, b2, c));
        assert_eq!(pool.free_count(), 3);
    }

    #[test]
    #[should_panic(expected = "tx_frames")]
    fn zero_tx_frames_panics() {
        let _ = FramePool::new(0, 64);
    }
}
