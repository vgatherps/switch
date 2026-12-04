use super::*;
use crate::iface::SocketHandle;
use crate::socket::tcp;
use crate::tests::{setup_eth, strip_eth, wrap_eth, TestingDevice};
use crate::time::Duration;

const LOCAL: Ipv4Address = Ipv4Address::new(192, 168, 1, 1);
const REMOTE: Ipv4Address = Ipv4Address::new(192, 168, 1, 2);
const START: Instant = Instant::from_millis_const(100);

fn connect(iface: &mut Interface, sockets: &mut TcpSet<'static>, port: u16) -> SocketHandle {
    let mut socket = tcp::Socket::test_socket(4096, 4096);
    socket.set_ack_delay(None);
    socket
        .connect(iface.context(), (REMOTE, 65000), (LOCAL, port))
        .unwrap();
    sockets.add(socket)
}

fn segment(port: u16, control: TcpControl, seq: i32, ack: TcpSeqNumber) -> TcpRepr<'static> {
    TcpRepr {
        src_port: 65000,
        dst_port: port,
        control,
        seq_number: TcpSeqNumber(seq),
        ack_number: Some(ack),
        window_len: 4096,
        window_scale: None,
        max_seg_size: Some(512),
        sack_permitted: false,
        sack_ranges: [None, None, None],
        timestamp: None,
        payload: &[],
    }
}

fn receive(iface: &mut Interface, sockets: &mut TcpSet, device: &mut TestingDevice, tcp: TcpRepr) {
    receive_at(iface, sockets, device, START, tcp);
}

fn receive_at(
    iface: &mut Interface,
    sockets: &mut TcpSet,
    device: &mut TestingDevice,
    now: Instant,
    tcp: TcpRepr,
) {
    queue_segment(device, tcp);
    assert_eq!(
        iface.poll_ingress_single(now, device, sockets),
        PollIngressSingleResult::SocketStateChanged
    );
}

fn queue_segment(device: &mut TestingDevice, tcp: TcpRepr) {
    let ip = Ipv4Repr {
        src_addr: REMOTE,
        dst_addr: LOCAL,
        next_header: IpProtocol::Tcp,
        payload_len: tcp.buffer_len(),
        hop_limit: 64,
    };
    let mut bytes = vec![0; ip.buffer_len() + tcp.buffer_len()];
    ip.emit(
        &mut Ipv4Packet::new_unchecked(&mut bytes),
        &ChecksumCapabilities::default(),
    );
    tcp.emit(
        &mut TcpPacket::new_unchecked(&mut bytes[ip.buffer_len()..]),
        &REMOTE.into(),
        &LOCAL.into(),
        &ChecksumCapabilities::default(),
    );
    device.rx_queue.push_back(wrap_eth(&bytes));
}

fn take_tcp(device: &mut TestingDevice) -> (u16, TcpControl, TcpSeqNumber, Vec<u8>) {
    let bytes = device.tx_queue.pop_front().unwrap();
    let ip = Ipv4Packet::new_checked(strip_eth(&bytes)).unwrap();
    assert!(ip.verify_checksum());
    let tcp = TcpRepr::parse(
        &TcpPacket::new_checked(ip.payload()).unwrap(),
        &LOCAL.into(),
        &REMOTE.into(),
        &ChecksumCapabilities::default(),
    )
    .unwrap();
    (
        tcp.src_port,
        tcp.control,
        tcp.seq_number,
        tcp.payload.to_vec(),
    )
}

fn establish(
    iface: &mut Interface,
    sockets: &mut TcpSet<'static>,
    device: &mut TestingDevice,
    port: u16,
) -> (SocketHandle, TcpSeqNumber) {
    let handle = connect(iface, sockets, port);
    iface.poll_egress(START, device, sockets);
    let (sent_port, control, seq, payload) = take_tcp(device);
    assert_eq!((sent_port, control), (port, TcpControl::Syn));
    assert!(payload.is_empty());
    receive(
        iface,
        sockets,
        device,
        segment(port, TcpControl::Syn, 100, seq + 1),
    );
    assert_eq!(sockets.get(handle).state(), tcp::State::Established);
    iface.poll_egress(START, device, sockets);
    let (sent_port, control, _, payload) = take_tcp(device);
    assert_eq!((sent_port, control), (port, TcpControl::None));
    assert!(payload.is_empty());
    assert_eq!(iface.poll_at(START, sockets), None);
    (handle, seq + 1)
}

fn send_for_rto(
    iface: &mut Interface,
    sockets: &mut TcpSet,
    device: &mut TestingDevice,
    handle: SocketHandle,
    rto: Duration,
) {
    sockets.get_mut(handle).seed_rto(rto);
    assert_eq!(sockets.get_mut(handle).send_slice(b"x"), Ok(1));
    iface.poll_egress(START, device, sockets);
    assert_eq!(take_tcp(device).3, b"x");
    assert!(device.tx_queue.is_empty());
}

fn idle_sockets(iface: &mut Interface, sockets: &mut TcpSet<'static>, device: &mut TestingDevice) {
    for port in 1234..1334 {
        establish(iface, sockets, device, port);
    }
}

struct RefusingDevice {
    inner: TestingDevice,
    remaining: usize,
}

impl Device for RefusingDevice {
    type RxToken<'a> = <TestingDevice as Device>::RxToken<'a>;
    type TxToken<'a> = <TestingDevice as Device>::TxToken<'a>;
    type FrameToken<'a> = <TestingDevice as Device>::FrameToken<'a>;

    fn capabilities(&self) -> DeviceCapabilities {
        self.inner.capabilities()
    }

    fn receive(&mut self, timestamp: Instant) -> Option<Self::RxToken<'_>> {
        self.inner.receive(timestamp)
    }

    fn transmit(&mut self, timestamp: Instant) -> Option<Self::TxToken<'_>> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        self.inner.transmit(timestamp)
    }

    fn transmit_frame(&mut self, timestamp: Instant) -> Option<Self::FrameToken<'_>> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        self.inner.transmit_frame(timestamp)
    }
}

#[test]
fn egress_idle_means_next_pass_does_nothing() {
    for scenario in [
        "burst", "refused", "bounded", "parked", "touched", "source", "due",
    ] {
        let (mut iface, mut sockets, mut device) = if scenario == "parked" {
            setup(Medium::Ethernet)
        } else {
            setup_eth()
        };
        let handle = if scenario == "parked" {
            connect(&mut iface, &mut sockets, 1234)
        } else {
            establish(&mut iface, &mut sockets, &mut device, 1234).0
        };
        match scenario {
            "burst" | "bounded" => {
                if scenario == "bounded" {
                    let other = establish(&mut iface, &mut sockets, &mut device, 1235).0;
                    sockets.get_mut(other).send_slice(&[2; 3 * 512]).unwrap();
                }
                sockets.get_mut(handle).send_slice(&[1; 3 * 512]).unwrap();
            }
            "due" => {
                send_for_rto(&mut iface, &mut sockets, &mut device, handle, Duration::from_millis(70));
            }
            "refused" => {
                sockets.get_mut(handle).send_slice(&[1; 512]).unwrap();
            }
            _ => {}
        }
        let mut device = RefusingDevice {
            inner: device,
            remaining: if matches!(scenario, "refused" | "due") { 0 } else { usize::MAX },
        };
        let now = if scenario == "due" {
            START + Duration::from_millis(70)
        } else {
            START
        };
        iface.poll_egress(now, &mut device, &mut sockets);
        match scenario {
            "burst" => assert_eq!(device.inner.tx_queue.len(), 3),
            "refused" => assert_eq!(sockets.ready_len(), 1),
            "bounded" => {
                assert_eq!(device.inner.tx_queue.len(), 2);
                assert!(sockets.dirty_list.is_empty());
                assert_eq!(sockets.ready_len(), 2);
            }
            "parked" => assert_eq!(sockets.waiting, vec![0]),
            "touched" => {
                sockets.get_mut(handle);
                assert_eq!(sockets.dirty_list, vec![0]);
            }
            "source" => {
                iface.update_ip_addrs(|addrs| addrs.clear());
                assert_eq!(sockets.get(handle).state(), tcp::State::Established);
                assert_eq!(iface.poll_at(now, &mut sockets), None);
            }
            "due" => {
                assert_eq!(iface.poll_at(now, &mut sockets), Some(Instant::ZERO));
                assert_eq!(sockets.stored_deadline(0), PollAt::Now);
                assert_eq!(sockets.ready_len(), 1);
                assert!(sockets.dirty_list.is_empty());
                assert!(sockets.waiting.is_empty());
                assert!(!sockets.egress_idle());
            }
            _ => unreachable!(),
        }
        let idle = iface.egress_idle(&sockets);
        assert_eq!(idle, matches!(scenario, "burst" | "source"), "{scenario}");
        let before = (
            device.inner.tx_queue.len(),
            sockets.ready_len(),
            sockets.dirty_list.clone(),
        );
        let contents = std::format!("{sockets:?}");
        if scenario == "refused" {
            // The retry is observable only once the device has room.
            device.remaining = 1;
        }
        let result = iface.poll_egress(now, &mut device, &mut sockets);
        let after = (
            device.inner.tx_queue.len(),
            sockets.ready_len(),
            sockets.dirty_list.clone(),
        );
        if idle || scenario == "parked" {
            assert_eq!(result, PollResult::None, "{scenario}");
            assert_eq!(before, after, "{scenario}");
            assert_eq!(contents, std::format!("{sockets:?}"), "{scenario}");
        } else {
            assert_ne!(before, after, "{scenario} must do work on the second pass");
        }
    }
}

#[test]
fn poll_at_reports_queued_send_due_now() {
    let (mut iface, mut sockets, mut device) = setup_eth();
    let (handle, _) = establish(&mut iface, &mut sockets, &mut device, 1234);
    sockets.get_mut(handle).send_slice(&[1; 64]).unwrap();
    assert_eq!(iface.poll_at(START, &mut sockets), Some(Instant::ZERO));
    assert_eq!(sockets.ready_len(), 1);
    assert_eq!(iface.poll_at(START, &mut sockets), Some(Instant::ZERO));
    iface.poll_egress(START, &mut device, &mut sockets);
    assert_eq!(take_tcp(&mut device).3, [1; 64]);
    assert_eq!(
        iface.poll_egress(START, &mut device, &mut sockets),
        PollResult::None
    );
    assert!(device.tx_queue.is_empty());
}

#[test]
fn refused_socket_retried_first() {
    let (mut iface, mut sockets, mut device) = setup_eth();
    let handles: Vec<_> = (1234..1237)
        .map(|port| establish(&mut iface, &mut sockets, &mut device, port).0)
        .collect();
    for handle in handles {
        sockets.get_mut(handle).send_slice(&[1; 1024]).unwrap();
    }
    let mut device = RefusingDevice {
        inner: device,
        remaining: 1,
    };
    iface.poll_egress(START, &mut device, &mut sockets);
    assert_eq!(take_tcp(&mut device.inner).0, 1234);
    assert!(device.inner.tx_queue.is_empty());
    device.remaining = 3;
    iface.poll_egress(START, &mut device, &mut sockets);
    for port in [1235, 1236, 1234] {
        assert_eq!(take_tcp(&mut device.inner).0, port);
    }
}

#[test]
fn timers_fire_among_idle_sockets() {
    for timer in ["RTO", "delayed ACK", "configured RTO", "TIME-WAIT"] {
        let (mut iface, mut sockets, mut device) = setup_eth();
        idle_sockets(&mut iface, &mut sockets, &mut device);
        let (handle, seq) = establish(&mut iface, &mut sockets, &mut device, 1334);
        let delay = match timer {
            "RTO" => {
                sockets.get_mut(handle).send_slice(b"abc").unwrap();
                iface.poll_egress(START, &mut device, &mut sockets);
                assert_eq!(take_tcp(&mut device).3, b"abc");
                // The handshake's 0 µs RTT sample gives the 50 ms RTO floor.
                Duration::from_millis(50)
            }
            "delayed ACK" => {
                sockets
                    .get_mut(handle)
                    .set_ack_delay(Some(Duration::from_millis(20)));
                receive(
                    &mut iface,
                    &mut sockets,
                    &mut device,
                    TcpRepr {
                        payload: b"a",
                        ..segment(1334, TcpControl::Psh, 101, seq)
                    },
                );
                Duration::from_millis(20)
            }
            "configured RTO" => {
                send_for_rto(&mut iface, &mut sockets, &mut device, handle, Duration::from_millis(300));
                Duration::from_millis(300)
            }
            "TIME-WAIT" => {
                sockets.close(handle);
                iface.poll_egress(START, &mut device, &mut sockets);
                assert_eq!(take_tcp(&mut device).1, TcpControl::Fin);
                receive(
                    &mut iface,
                    &mut sockets,
                    &mut device,
                    segment(1334, TcpControl::Fin, 101, seq + 1),
                );
                iface.poll_egress(START, &mut device, &mut sockets);
                assert_eq!(take_tcp(&mut device).1, TcpControl::None);
                assert_eq!(sockets.get(handle).state(), tcp::State::TimeWait);
                Duration::from_secs(10)
            }
            _ => unreachable!(),
        };
        let deadline = START + delay;
        assert_eq!(
            iface.poll_at(START, &mut sockets),
            Some(Instant::from_millis(match timer {
                "RTO" => 128,
                "delayed ACK" => 120,
                "configured RTO" => 384,
                "TIME-WAIT" => 9216,
                _ => unreachable!(),
            })),
            "{timer}"
        );
        assert!(device.tx_queue.is_empty(), "{timer}");
        let before = deadline - Duration::from_micros(1);
        iface.poll(before, &mut device, &mut sockets);
        assert!(device.tx_queue.is_empty(), "{timer}");
        assert_eq!(
            iface.poll_at(before, &mut sockets),
            Some(deadline),
            "{timer}"
        );
        iface.poll(deadline, &mut device, &mut sockets);
        if timer == "TIME-WAIT" {
            assert_eq!(sockets.get(handle).state(), tcp::State::Closed);
            assert!(device.tx_queue.is_empty());
            assert_eq!(iface.poll_at(deadline, &mut sockets), None);
        } else {
            let (port, control, sent_seq, payload) = take_tcp(&mut device);
            assert_eq!(
                (port, control),
                (
                    1334,
                    if matches!(timer, "RTO" | "configured RTO") {
                        TcpControl::Psh
                    } else {
                        TcpControl::None
                    }
                )
            );
            match timer {
                "RTO" => {
                    assert_eq!(sent_seq, seq);
                    assert_eq!(payload, b"abc");
                }
                "delayed ACK" => assert!(payload.is_empty()),
                "configured RTO" => {
                    assert_eq!(sent_seq, seq);
                    assert_eq!(payload, b"x");
                }
                _ => unreachable!(),
            }
            assert!(device.tx_queue.is_empty());
        }
    }
}

#[test]
fn remove_queued_socket_before_slot_reuse() {
    let (mut iface, mut sockets, mut device) = setup_eth();
    let a = establish(&mut iface, &mut sockets, &mut device, 1234).0;
    let b = establish(&mut iface, &mut sockets, &mut device, 1235).0;
    for handle in [a, b] {
        sockets.get_mut(handle).send_slice(&[1; 1024]).unwrap();
    }
    iface.poll_egress(START, &mut device, &mut sockets);
    device.tx_queue.clear();
    let mut removed = sockets.take(a);
    removed.abort();
    removed.listen(1234).unwrap();
    let reused = sockets.add(removed);
    assert_ne!(reused, a);
    iface.poll_egress(START, &mut device, &mut sockets);
    assert_eq!(take_tcp(&mut device).0, 1235);
    assert!(device.tx_queue.is_empty());
}

#[test]
fn lone_socket_sends_its_window_in_one_visit() {
    let (mut iface, mut sockets, mut device) = setup_eth();
    let (handle, seq) = establish(&mut iface, &mut sockets, &mut device, 1234);
    assert_eq!(
        sockets.get_mut(handle).send_slice(&[1; 4 * 512]),
        Ok(4 * 512)
    );
    assert_eq!(
        iface.poll_egress(START, &mut device, &mut sockets),
        PollResult::SocketStateChanged
    );
    assert_eq!(device.tx_queue.len(), 4);
    for frame in 0..4 {
        let (port, control, sent_seq, payload) = take_tcp(&mut device);
        assert_eq!((port, sent_seq), (1234, seq + frame * 512));
        assert_eq!(
            control,
            if frame == 3 {
                TcpControl::Psh
            } else {
                TcpControl::None
            }
        );
        assert_eq!(payload, [1; 512]);
    }
    assert_eq!(
        iface.poll_egress(START, &mut device, &mut sockets),
        PollResult::None
    );
    assert!(device.tx_queue.is_empty());
    // The handshake's 0 µs RTT sample gives the 50 ms RTO floor: due at 150 ms, which the
    // wheel reports at its 128 ms slot boundary.
    assert_eq!(
        iface.poll_at(START, &mut sockets),
        Some(Instant::from_millis(128))
    );
}

/// While another socket is ready a visit sends one segment; once the other has nothing left,
/// the remaining socket is alone and bursts within the same pass.
#[test]
fn one_segment_per_visit_while_others_wait_then_lone_burst() {
    for a_segments in [4, 1] {
        let (mut iface, mut sockets, mut device) = setup_eth();
        let (a, a_seq) = establish(&mut iface, &mut sockets, &mut device, 1234);
        let (b, b_seq) = establish(&mut iface, &mut sockets, &mut device, 1235);
        assert_eq!(
            sockets.get_mut(a).send_slice(&vec![1; a_segments * 512]),
            Ok(a_segments * 512)
        );
        assert_eq!(sockets.get_mut(b).send_slice(&[2; 4 * 512]), Ok(4 * 512));
        let expected: &[&[usize]] = if a_segments == 4 {
            &[&[0, 1], &[0, 1], &[0, 1], &[0, 1], &[]]
        } else {
            &[&[0, 1, 1, 1, 1], &[]]
        };
        let mut sent = [0, 0];
        for (pass_number, pass) in expected.iter().enumerate() {
            assert_eq!(
                iface.poll_egress(START, &mut device, &mut sockets),
                if pass.is_empty() {
                    PollResult::None
                } else {
                    PollResult::SocketStateChanged
                }
            );
            assert!(sockets.dirty_list.is_empty());
            assert_eq!(
                sockets.ready_len(),
                if a_segments == 4 && pass_number < 3 { 2 } else { 0 }
            );
            assert_eq!(device.tx_queue.len(), pass.len());
            for &index in *pass {
                let (port, control, seq, payload) = take_tcp(&mut device);
                let (expected_port, first_seq, segments) = if index == 0 {
                    (1234, a_seq, a_segments)
                } else {
                    (1235, b_seq, 4)
                };
                assert_eq!((port, seq), (expected_port, first_seq + sent[index] * 512));
                sent[index] += 1;
                assert_eq!(
                    control,
                    if sent[index] as usize == segments {
                        TcpControl::Psh
                    } else {
                        TcpControl::None
                    }
                );
                assert_eq!(payload, vec![index as u8 + 1; 512]);
            }
            assert!(device.tx_queue.is_empty());
        }
        assert_eq!(sent, [a_segments, 4]);
        assert_eq!(
            iface.poll_egress(START, &mut device, &mut sockets),
            PollResult::None
        );
        assert!(device.tx_queue.is_empty());
    }
}

#[test]
fn rto_deadlines_retransmit_in_expiry_order() {
    let (mut iface, mut sockets, mut device) = setup_eth();
    let handles: Vec<_> = (1234..1237)
        .map(|port| establish(&mut iface, &mut sockets, &mut device, port))
        .collect();
    for index in [2, 0, 1] {
        send_for_rto(&mut iface, &mut sockets, &mut device, handles[index].0,
            Duration::from_millis([80, 60, 70][index]));
    }
    assert_eq!(iface.poll_at(START, &mut sockets), Some(Instant::from_millis(160)));
    iface.poll_egress(Instant::from_millis(180), &mut device, &mut sockets);
    for index in [1, 2, 0] {
        let (port, control, sent_seq, payload) = take_tcp(&mut device);
        let seq = handles[index].1;
        assert_eq!((port, control, sent_seq), (1234 + index as u16, TcpControl::Psh, seq));
        assert_eq!(payload, b"x");
        assert_eq!(sockets.get(handles[index].0).state(), tcp::State::Established);
    }
    assert!(device.tx_queue.is_empty());
}

/// Out-of-order `data` at offsets `starts` (past the first in-order byte, 101) for `port`.
fn hold_out_of_order(
    iface: &mut Interface,
    sockets: &mut TcpSet<'static>,
    device: &mut TestingDevice,
    port: u16,
    ack: TcpSeqNumber,
    starts: &[i32],
) {
    for &start in starts {
        let mut tcp = segment(port, TcpControl::None, 101 + start, ack);
        tcp.max_seg_size = None;
        tcp.payload = b"12345";
        receive(iface, sockets, device, tcp);
    }
    device.tx_queue.clear();
}

/// The in-order bytes `handle` delivers once the 10-byte gap at 101 fills.
fn fill_gap(
    iface: &mut Interface,
    sockets: &mut TcpSet<'static>,
    device: &mut TestingDevice,
    (handle, port, ack): (SocketHandle, u16, TcpSeqNumber),
) -> usize {
    let mut tcp = segment(port, TcpControl::None, 101, ack);
    tcp.max_seg_size = None;
    tcp.payload = b"0123456789";
    receive(iface, sockets, device, tcp);
    let mut delivered = 0;
    while let Some(frame) = sockets.get_mut(handle).recv().unwrap() {
        delivered += frame.payload().len();
    }
    delivered
}

/// A low receive pool takes frames from the socket holding the most out-of-order frames, the
/// farthest from its in-order data first, and no more than asked; then from the next-largest.
#[test]
fn pool_low_prunes_the_largest_holder_only_as_far_as_needed() {
    let (mut iface, mut sockets, mut device) = setup_eth();
    let (s1, ack1) = establish(&mut iface, &mut sockets, &mut device, 1234);
    let (s2, ack2) = establish(&mut iface, &mut sockets, &mut device, 1235);
    hold_out_of_order(&mut iface, &mut sockets, &mut device, 1234, ack1, &[10, 20, 30, 40]);
    hold_out_of_order(&mut iface, &mut sockets, &mut device, 1235, ack2, &[10, 20]);

    // S1 holds 4 and gives 3, its farthest; S2 holds 2 and keeps them.
    assert_eq!(sockets.prune_out_of_order(3), 3);
    let views = |sockets: &TcpSet<'_>| [s1, s2].map(|handle| sockets.get(handle).out_of_order_views());
    assert_eq!(views(&sockets), [1, 2]);
    // Now S2 is the largest holder.
    assert_eq!(sockets.prune_out_of_order(2), 2);
    assert_eq!(views(&sockets), [1, 0]);
    // Only S1's nearest frame is left.
    assert_eq!(sockets.prune_out_of_order(5), 1);
    assert_eq!(sockets.prune_out_of_order(1), 0);

    // S1 kept the frame next to its gap until the last round; S2's went in the second.
    assert_eq!(fill_gap(&mut iface, &mut sockets, &mut device, (s2, 1235, ack2)), 10);
    assert_eq!(fill_gap(&mut iface, &mut sockets, &mut device, (s1, 1234, ack1)), 10);
}

/// Multi-socket round-robin TX and device backpressure (Exhausted) reschedule sockets
/// without spuriously firing armed RX or TX readiness tokens.
#[test]
fn socket_egress_multi_socket_and_backpressure_fire_zero_tokens() {
    use crate::iface::ReadySide::{Rx, Tx};

    let (mut iface, mut sockets, mut device) = setup_eth();
    let a = establish(&mut iface, &mut sockets, &mut device, 1234).0;
    let b = establish(&mut iface, &mut sockets, &mut device, 1235).0;
    assert_eq!(sockets.get_mut(a).send_slice(&[1; 3 * 512]), Ok(3 * 512));
    assert_eq!(sockets.get_mut(b).send_slice(&[2; 3 * 512]), Ok(3 * 512));
    while sockets.pop_fired().is_some() {}

    sockets.arm(a, Rx, 10);
    sockets.arm(a, Tx, 11);
    sockets.arm(b, Rx, 20);
    sockets.arm(b, Tx, 21);

    // First pass sends 1 segment from each socket and re-queues both onto ready.
    assert_eq!(
        iface.poll_egress(START, &mut device, &mut sockets),
        PollResult::SocketStateChanged
    );
    assert_eq!(device.tx_queue.len(), 2);
    assert_eq!(sockets.pop_fired(), None, "multi-socket round-robin must not fire tokens");
    device.tx_queue.clear();

    // Device refusal (Exhausted) mid-egress must not fire armed tokens either.
    let mut refusing = RefusingDevice {
        inner: device,
        remaining: 0,
    };
    assert_eq!(
        iface.poll_egress(START, &mut refusing, &mut sockets),
        PollResult::None
    );
    assert_eq!(sockets.pop_fired(), None, "backpressure Exhausted must not fire tokens");

    // Draining remaining segments fires nothing until a state change or peer ACK.
    refusing.remaining = usize::MAX;
    while iface.poll_egress(START, &mut refusing, &mut sockets) == PollResult::SocketStateChanged {
        refusing.inner.tx_queue.clear();
    }
    assert_eq!(sockets.pop_fired(), None, "egress data drain must not fire tokens");
    assert!(sockets.disarm(a, Rx));
    assert!(sockets.disarm(a, Tx));
    assert!(sockets.disarm(b, Rx));
    assert!(sockets.disarm(b, Tx));
}
