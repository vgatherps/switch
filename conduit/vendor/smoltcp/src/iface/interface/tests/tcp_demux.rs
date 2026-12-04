use super::*;
use crate::iface::SocketHandle;
use crate::socket::tcp;
use crate::tests::{setup_eth, strip_eth, wrap_eth, TestingDevice};

const LOCAL_ADDR: Ipv4Address = Ipv4Address::new(192, 168, 1, 1);
const REMOTE_ADDR: Ipv4Address = Ipv4Address::new(192, 168, 1, 2);
const LOCAL_PORT: u16 = 1234;
const REMOTE_PORT: u16 = 65000;
const REMOTE_SEQ: TcpSeqNumber = TcpSeqNumber(100);

fn socket() -> tcp::Socket<'static> {
    let mut socket = tcp::Socket::test_socket(64, 64);
    socket.set_ack_delay(None);
    socket
}

fn segment(control: TcpControl, seq: TcpSeqNumber, ack: Option<TcpSeqNumber>) -> TcpRepr<'static> {
    TcpRepr {
        src_port: REMOTE_PORT,
        dst_port: LOCAL_PORT,
        control,
        seq_number: seq,
        ack_number: ack,
        window_len: 64,
        window_scale: None,
        max_seg_size: None,
        sack_permitted: false,
        sack_ranges: [None, None, None],
        timestamp: None,
        payload: &[],
    }
}

fn receive(
    iface: &mut Interface,
    sockets: &mut TcpSet,
    device: &mut TestingDevice,
    now: Instant,
    tcp: TcpRepr,
) {
    device.rx_queue.push_back(wrap_eth(&packet_bytes(tcp)));
    iface.poll(now, device, sockets);
}

fn packet_bytes(tcp: TcpRepr) -> Vec<u8> {
    packet_bytes_to(tcp, LOCAL_ADDR)
}

fn packet_bytes_to(tcp: TcpRepr, dst_addr: Ipv4Address) -> Vec<u8> {
    let ip = Ipv4Repr {
        src_addr: REMOTE_ADDR,
        dst_addr,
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
        &REMOTE_ADDR.into(),
        &dst_addr.into(),
        &ChecksumCapabilities::default(),
    );
    bytes
}

#[track_caller]
fn take_reply(device: &mut TestingDevice) -> Vec<u8> {
    assert_eq!(device.tx_queue.len(), 1);
    device.tx_queue.pop_front().unwrap()
}

fn reply(bytes: &[u8]) -> TcpRepr<'_> {
    let ip = Ipv4Packet::new_checked(strip_eth(bytes)).unwrap();
    assert!(ip.verify_checksum());
    assert_eq!(ip.src_addr(), LOCAL_ADDR);
    assert_eq!(ip.dst_addr(), REMOTE_ADDR);
    assert_eq!(ip.next_header(), IpProtocol::Tcp);
    TcpRepr::parse(
        &TcpPacket::new_checked(ip.payload()).unwrap(),
        &LOCAL_ADDR.into(),
        &REMOTE_ADDR.into(),
        &ChecksumCapabilities::default(),
    )
    .unwrap()
}

#[track_caller]
fn assert_control(tcp: &TcpRepr, port: u16, control: TcpControl, ack: Option<TcpSeqNumber>) {
    assert_eq!(tcp.src_port, port);
    assert_eq!(tcp.dst_port, REMOTE_PORT);
    assert_eq!(tcp.control, control);
    assert_eq!(tcp.ack_number, ack);
    assert!(tcp.payload.is_empty());
}

fn establish(
    iface: &mut Interface,
    sockets: &mut TcpSet<'static>,
    device: &mut TestingDevice,
) -> (SocketHandle, TcpSeqNumber) {
    establish_with_options(iface, sockets, device, REMOTE_SEQ, None)
}

fn establish_with_options(
    iface: &mut Interface,
    sockets: &mut TcpSet<'static>,
    device: &mut TestingDevice,
    peer_seq: TcpSeqNumber,
    tsval: Option<u32>,
) -> (SocketHandle, TcpSeqNumber) {
    let mut listener = socket();
    listener.listen(LOCAL_PORT).unwrap();
    let handle = sockets.add(listener);
    receive(
        iface,
        sockets,
        device,
        Instant::ZERO,
        TcpRepr {
            timestamp: tsval.map(|ts| TcpTimestampRepr::new(ts, 0)),
            ..segment(TcpControl::Syn, peer_seq, None)
        },
    );
    assert_eq!(sockets.get(handle).state(), tcp::State::SynReceived);
    let bytes = take_reply(device);
    let synack = reply(&bytes);
    assert_control(&synack, LOCAL_PORT, TcpControl::Syn, Some(peer_seq + 1));
    let local_seq = synack.seq_number + 1;
    receive(
        iface,
        sockets,
        device,
        Instant::ZERO,
        TcpRepr {
            timestamp: tsval.map(|ts| TcpTimestampRepr::new(ts, 1)),
            ..segment(TcpControl::None, peer_seq + 1, Some(local_seq))
        },
    );
    assert_eq!(sockets.get(handle).state(), tcp::State::Established);
    assert!(device.tx_queue.is_empty());
    (handle, local_seq)
}

/// An established connection on the test tuple, built in another set and added to `sockets`,
/// whose tuple must be free.
fn adopt_connection(sockets: &mut TcpSet<'static>, local_seq: TcpSeqNumber) -> SocketHandle {
    let (mut iface, mut other_sockets, mut device) = setup_eth();
    let (handle, other_seq) = establish(&mut iface, &mut other_sockets, &mut device);
    assert_eq!(other_seq, local_seq);
    let socket = other_sockets.take(handle);
    sockets.add(socket)
}

#[test]
fn ingress_syncs_app_listeners_and_rekeys_after_each_syn() {
    for entry in ["batch", "single", "udp_single"] {
        let (mut iface, mut sockets, mut device) = setup_eth();
        let handles: Vec<_> = (0..2).map(|_| sockets.add(socket())).collect();
        for &handle in &handles {
            sockets.listen(handle, LOCAL_PORT).unwrap();
        }
        let syn = segment(TcpControl::Syn, REMOTE_SEQ, None);
        for port in [REMOTE_PORT, REMOTE_PORT + 1] {
            device.rx_queue.push_back(wrap_eth(&packet_bytes(TcpRepr {
                src_port: port,
                ..syn
            })));
        }
        if entry == "batch" {
            iface.poll(Instant::ZERO, &mut device, &mut sockets);
        } else {
            for _ in 0..2 {
                let result = if entry == "single" {
                    iface.poll_ingress_single(Instant::ZERO, &mut device, &mut sockets)
                } else {
                    let mut udp = crate::iface::UdpSet::new(0, crate::tests::tx_test_source(1472));
                    iface.poll_ingress_single_udp(
                        Instant::ZERO, &mut device, &mut sockets, &mut udp,
                    )
                };
                assert_eq!(result, PollIngressSingleResult::SocketStateChanged);
            }
            assert_eq!(sockets.dirty_list, vec![0, 1]);
            iface.poll_egress(Instant::ZERO, &mut device, &mut sockets);
        }
        assert!(device.rx_queue.is_empty());
        assert_eq!(device.tx_queue.len(), 2);
        for (index, port) in [REMOTE_PORT, REMOTE_PORT + 1].into_iter().enumerate() {
            let bytes = device.tx_queue.pop_front().unwrap();
            let tcp = reply(&bytes);
            assert_eq!((tcp.src_port, tcp.dst_port), (LOCAL_PORT, port));
            assert_eq!(tcp.control, TcpControl::Syn);
            assert_eq!(tcp.ack_number, Some(REMOTE_SEQ + 1));
            assert!(tcp.payload.is_empty());
            assert_eq!(sockets.get(handles[index]).state(), tcp::State::SynReceived);
            assert_eq!(sockets.get(handles[index]).remote_endpoint().unwrap().port, port);
        }
    }
}

#[test]
fn ingress_commits_payload_after_reply_dispatch() {
    let (mut iface, mut sockets, mut device) = setup_eth();
    let (handle, local_seq) = establish(&mut iface, &mut sockets, &mut device);
    receive(
        &mut iface,
        &mut sockets,
        &mut device,
        Instant::ZERO,
        TcpRepr {
            payload: b"def",
            ..segment(TcpControl::None, REMOTE_SEQ + 4, Some(local_seq))
        },
    );
    let bytes = take_reply(&mut device);
    assert!(sockets.pending_rx_attach.is_none());
    assert_control(
        &reply(&bytes),
        LOCAL_PORT,
        TcpControl::None,
        Some(REMOTE_SEQ + 1),
    );

    receive(
        &mut iface,
        &mut sockets,
        &mut device,
        Instant::ZERO,
        TcpRepr {
            payload: b"abc",
            ..segment(TcpControl::None, REMOTE_SEQ + 1, Some(local_seq))
        },
    );
    let bytes = take_reply(&mut device);
    assert!(sockets.pending_rx_attach.is_none());
    assert_control(
        &reply(&bytes),
        LOCAL_PORT,
        TcpControl::None,
        Some(REMOTE_SEQ + 7),
    );
    let socket = sockets.get_mut(handle);
    assert_eq!(
        socket.recv().map(|frame| frame.unwrap().payload().to_vec()),
        Ok(b"abc".to_vec())
    );
    assert_eq!(socket.recv_queue(), 3);
    assert_eq!(
        socket.recv().map(|frame| frame.unwrap().payload().to_vec()),
        Ok(b"def".to_vec())
    );
    assert_eq!(socket.recv_queue(), 0);
}

#[track_caller]
fn receive_data(
    iface: &mut Interface,
    sockets: &mut TcpSet,
    device: &mut TestingDevice,
    now: Instant,
    handle: SocketHandle,
    local_seq: TcpSeqNumber,
) {
    receive(
        iface,
        sockets,
        device,
        now,
        TcpRepr {
            payload: b"abc",
            ..segment(TcpControl::Psh, REMOTE_SEQ + 1, Some(local_seq))
        },
    );
    let mut data = Vec::new();
    while let Some(frame) = sockets.get_mut(handle).recv().unwrap() {
        data.extend_from_slice(frame.payload());
    }
    assert_eq!(data.len(), 3);
    assert_eq!(&data, b"abc");
}

#[track_caller]
fn assert_data_received(
    iface: &mut Interface,
    sockets: &mut TcpSet,
    device: &mut TestingDevice,
    now: Instant,
    handle: SocketHandle,
    local_seq: TcpSeqNumber,
) {
    receive_data(iface, sockets, device, now, handle, local_seq);
    assert_eq!(sockets.get(handle).state(), tcp::State::Established);
    let bytes = take_reply(device);
    assert_control(
        &reply(&bytes),
        LOCAL_PORT,
        TcpControl::None,
        Some(REMOTE_SEQ + 4),
    );
}

#[test]
fn two_listeners_lowest_slot_takes_syn() {
    let (mut iface, mut sockets, mut device) = setup_eth();
    let mut first = socket();
    first.listen(LOCAL_PORT).unwrap();
    let first = sockets.add(first);
    let mut second = socket();
    second.listen(LOCAL_PORT).unwrap();
    let second = sockets.add(second);

    receive(
        &mut iface,
        &mut sockets,
        &mut device,
        Instant::ZERO,
        segment(TcpControl::Syn, REMOTE_SEQ, None),
    );
    assert_eq!(sockets.get(first).state(), tcp::State::SynReceived);
    assert_eq!(sockets.get(second).state(), tcp::State::Listen);
    let bytes = take_reply(&mut device);
    assert_control(
        &reply(&bytes),
        LOCAL_PORT,
        TcpControl::Syn,
        Some(REMOTE_SEQ + 1),
    );

    let first_seq = reply(&bytes).seq_number + 1;
    receive(
        &mut iface,
        &mut sockets,
        &mut device,
        Instant::ZERO,
        TcpRepr {
            src_port: REMOTE_PORT + 1,
            ..segment(TcpControl::Syn, REMOTE_SEQ, None)
        },
    );
    assert_eq!(sockets.get(first).state(), tcp::State::SynReceived);
    assert_eq!(sockets.get(second).state(), tcp::State::SynReceived);
    let bytes = take_reply(&mut device);
    let synack = reply(&bytes);
    assert_eq!(synack.dst_port, REMOTE_PORT + 1);
    assert_eq!(synack.control, TcpControl::Syn);
    assert_eq!(synack.ack_number, Some(REMOTE_SEQ + 1));

    receive(
        &mut iface,
        &mut sockets,
        &mut device,
        Instant::ZERO,
        segment(TcpControl::None, REMOTE_SEQ + 1, Some(first_seq)),
    );
    assert_eq!(sockets.get(first).state(), tcp::State::Established);
    assert_eq!(sockets.get(second).state(), tcp::State::SynReceived);
    assert!(device.tx_queue.is_empty());
    assert_data_received(
        &mut iface,
        &mut sockets,
        &mut device,
        Instant::ZERO,
        first,
        first_seq,
    );
    assert_eq!(sockets.get(second).recv_queue(), 0);
}

/// The cached exact lookup follows a tuple to a new slot: after the connection in the cached
/// slot is removed, a socket in another slot that takes the same tuple gets its segments.
#[test]
fn fast_path_follows_tuple_to_a_new_slot() {
    let (mut iface, mut sockets, mut device) = setup_eth();
    let empty = sockets.add(socket());
    let (first, local_seq) = establish(&mut iface, &mut sockets, &mut device);
    assert_data_received(
        &mut iface,
        &mut sockets,
        &mut device,
        Instant::ZERO,
        first,
        local_seq,
    );
    sockets.remove(first);
    sockets.remove(empty);
    let moved = adopt_connection(&mut sockets, local_seq);
    assert_ne!(moved.to_string(), first.to_string());
    assert_data_received(
        &mut iface,
        &mut sockets,
        &mut device,
        Instant::ZERO,
        moved,
        local_seq,
    );
}

#[test]
fn alternating_established_tuples_use_their_own_slots() {
    let (mut iface, mut sockets, mut device) = setup_eth();
    let (first, first_seq) = establish(&mut iface, &mut sockets, &mut device);
    let mut listener = socket();
    listener.listen(LOCAL_PORT).unwrap();
    let second = sockets.add(listener);
    receive(
        &mut iface,
        &mut sockets,
        &mut device,
        Instant::ZERO,
        TcpRepr {
            src_port: REMOTE_PORT + 1,
            ..segment(TcpControl::Syn, REMOTE_SEQ, None)
        },
    );
    assert_eq!(sockets.get(second).state(), tcp::State::SynReceived);
    let bytes = take_reply(&mut device);
    let synack = reply(&bytes);
    assert_eq!(synack.dst_port, REMOTE_PORT + 1);
    assert_eq!(synack.control, TcpControl::Syn);
    let second_seq = synack.seq_number + 1;
    receive(
        &mut iface,
        &mut sockets,
        &mut device,
        Instant::ZERO,
        TcpRepr {
            src_port: REMOTE_PORT + 1,
            ..segment(TcpControl::None, REMOTE_SEQ + 1, Some(second_seq))
        },
    );
    assert_eq!(sockets.get(first).state(), tcp::State::Established);
    assert_eq!(sockets.get(second).state(), tcp::State::Established);
    assert!(device.tx_queue.is_empty());

    for offset in 0..2 {
        for (handle, other, port, local_seq, payload) in [
            (first, second, REMOTE_PORT, first_seq, &b"a"[..]),
            (second, first, REMOTE_PORT + 1, second_seq, &b"b"[..]),
        ] {
            let other_len = sockets.get(other).recv_queue();
            receive(
                &mut iface,
                &mut sockets,
                &mut device,
                Instant::ZERO,
                TcpRepr {
                    src_port: port,
                    payload,
                    ..segment(TcpControl::Psh, REMOTE_SEQ + 1 + offset, Some(local_seq))
                },
            );
            assert_eq!(sockets.get(handle).recv_queue(), offset + 1);
            assert_eq!(sockets.get(other).recv_queue(), other_len);
            let bytes = take_reply(&mut device);
            let ack = reply(&bytes);
            assert_eq!(ack.dst_port, port);
            assert_eq!(ack.control, TcpControl::None);
            assert_eq!(ack.ack_number, Some(REMOTE_SEQ + 2 + offset));
        }
    }
    for (handle, expected) in [(first, b"aa"), (second, b"bb")] {
        let mut data = Vec::new();
        while let Some(frame) = sockets.get_mut(handle).recv().unwrap() {
            data.extend_from_slice(frame.payload());
        }
        assert_eq!(data.len(), 2);
        assert_eq!(&data, expected);
    }
}

#[track_caller]
fn assert_old_tuple_rst(
    iface: &mut Interface,
    sockets: &mut TcpSet,
    device: &mut TestingDevice,
    now: Instant,
    peer_seq: TcpSeqNumber,
    local_seq: TcpSeqNumber,
) {
    receive(
        iface,
        sockets,
        device,
        now,
        segment(TcpControl::None, peer_seq, Some(local_seq)),
    );
    let bytes = take_reply(device);
    let rst = reply(&bytes);
    assert_control(&rst, LOCAL_PORT, TcpControl::Rst, None);
    assert_eq!(rst.seq_number, local_seq);
    assert_eq!(rst.window_len, 0);
}

#[track_caller]
fn assert_listener_receives_syn(
    iface: &mut Interface,
    sockets: &mut TcpSet,
    device: &mut TestingDevice,
    handle: SocketHandle,
    port: u16,
) {
    assert_eq!(sockets.get(handle).state(), tcp::State::Listen);
    receive(
        iface,
        sockets,
        device,
        Instant::ZERO,
        TcpRepr {
            dst_port: port,
            ..segment(TcpControl::Syn, REMOTE_SEQ, None)
        },
    );
    assert_eq!(sockets.get(handle).state(), tcp::State::SynReceived);
    let bytes = take_reply(device);
    assert_control(&reply(&bytes), port, TcpControl::Syn, Some(REMOTE_SEQ + 1));
}

/// A listener bound to the SYN's destination address beats an all-IP listener on the port,
/// in either slot order; then an exact tuple beats any listener.
#[test]
fn precedence_across_match_classes() {
    for bound_first in [false, true] {
        let (mut iface, mut sockets, mut device) = setup_eth();
        let mut wildcard = socket();
        wildcard.listen(LOCAL_PORT).unwrap();
        let mut bound = socket();
        bound.listen((LOCAL_ADDR, LOCAL_PORT)).unwrap();
        let (bound, wildcard) = if bound_first {
            (sockets.add(bound), sockets.add(wildcard))
        } else {
            let wildcard = sockets.add(wildcard);
            (sockets.add(bound), wildcard)
        };
        assert_listener_receives_syn(&mut iface, &mut sockets, &mut device, bound, LOCAL_PORT);
        assert_eq!(sockets.get(wildcard).state(), tcp::State::Listen);
    }

    let (mut iface, mut sockets, mut device) = setup_eth();
    let listener = sockets.add(socket());
    let (connected, local_seq) = establish(&mut iface, &mut sockets, &mut device);
    sockets.listen(listener, LOCAL_PORT).unwrap();
    assert_data_received(
        &mut iface,
        &mut sockets,
        &mut device,
        Instant::ZERO,
        connected,
        local_seq,
    );
    assert_eq!(sockets.get(listener).state(), tcp::State::Listen);
    receive(
        &mut iface,
        &mut sockets,
        &mut device,
        Instant::ZERO,
        TcpRepr {
            src_port: REMOTE_PORT + 1,
            ..segment(TcpControl::Syn, REMOTE_SEQ, None)
        },
    );
    assert_eq!(sockets.get(listener).state(), tcp::State::SynReceived);
    assert_eq!(sockets.get(connected).state(), tcp::State::Established);
    assert_eq!(sockets.get(connected).recv_queue(), 0);
    let bytes = take_reply(&mut device);
    let synack = reply(&bytes);
    assert_eq!(synack.dst_port, REMOTE_PORT + 1);
    assert_eq!(synack.control, TcpControl::Syn);
    assert_eq!(synack.ack_number, Some(REMOTE_SEQ + 1));
    receive(
        &mut iface,
        &mut sockets,
        &mut device,
        Instant::ZERO,
        TcpRepr {
            src_port: REMOTE_PORT + 2,
            ..segment(TcpControl::Rst, REMOTE_SEQ, None)
        },
    );
    assert!(device.tx_queue.is_empty());
    assert_eq!(sockets.get(listener).state(), tcp::State::SynReceived);
    assert_eq!(sockets.get(connected).state(), tcp::State::Established);
}

#[test]
fn exact_tuple_takes_syn_before_lower_listener() {
    for bound in [false, true] {
        for exact_first in [false, true] {
            let (mut iface, mut sockets, mut device) = setup_eth();
            let mut listener = socket();
            if bound {
                listener.listen((LOCAL_ADDR, LOCAL_PORT)).unwrap();
            } else {
                listener.listen(LOCAL_PORT).unwrap();
            }
            let mut exact = socket();
            exact
                .connect(
                    iface.context(),
                    (REMOTE_ADDR, REMOTE_PORT),
                    (LOCAL_ADDR, LOCAL_PORT),
                )
                .unwrap();
            let (first, second) = if exact_first {
                (sockets.add(exact), sockets.add(listener))
            } else {
                (sockets.add(listener), sockets.add(exact))
            };
            iface.poll(Instant::ZERO, &mut device, &mut sockets);
            let bytes = take_reply(&mut device);
            assert_control(&reply(&bytes), LOCAL_PORT, TcpControl::Syn, None);

            receive(
                &mut iface,
                &mut sockets,
                &mut device,
                Instant::ZERO,
                segment(TcpControl::Syn, REMOTE_SEQ, None),
            );
            let (exact, listener) = if exact_first {
                (first, second)
            } else {
                (second, first)
            };
            assert_eq!(sockets.get(exact).state(), tcp::State::SynReceived);
            assert_eq!(sockets.get(listener).state(), tcp::State::Listen);
            let bytes = take_reply(&mut device);
            let synack = reply(&bytes);
            assert_control(&synack, LOCAL_PORT, TcpControl::Syn, Some(REMOTE_SEQ + 1));
            assert_data_received(
                &mut iface,
                &mut sockets,
                &mut device,
                Instant::ZERO,
                exact,
                synack.seq_number + 1,
            );
            assert_eq!(sockets.get(listener).recv_queue(), 0);
        }
    }
}

#[test]
fn incoming_rst_closes_established_socket() {
    let (mut iface, mut sockets, mut device) = setup_eth();
    let (handle, local_seq) = establish(&mut iface, &mut sockets, &mut device);
    receive(
        &mut iface,
        &mut sockets,
        &mut device,
        Instant::ZERO,
        segment(TcpControl::Rst, REMOTE_SEQ + 1, None),
    );
    assert_eq!(sockets.get(handle).state(), tcp::State::Closed);
    assert!(device.tx_queue.is_empty());
    assert_eq!(sockets.get(handle).recv_queue(), 0);
    assert_old_tuple_rst(
        &mut iface,
        &mut sockets,
        &mut device,
        Instant::ZERO,
        REMOTE_SEQ + 1,
        local_seq,
    );
    assert_eq!(sockets.get(handle).state(), tcp::State::Closed);
}

#[test]
fn app_abort_closes_established_socket_after_idle() {
    let (mut iface, mut sockets, mut device) = setup_eth();
    let (handle, local_seq) = establish(&mut iface, &mut sockets, &mut device);

    iface.poll(Instant::from_millis(5), &mut device, &mut sockets);
    assert_eq!(sockets.get(handle).state(), tcp::State::Established);
    assert!(device.tx_queue.is_empty());
    assert_eq!(iface.poll_at(Instant::from_millis(11), &mut sockets), None);
    iface.poll(Instant::from_millis(11), &mut device, &mut sockets);
    assert_eq!(sockets.get(handle).state(), tcp::State::Established);
    assert!(device.tx_queue.is_empty());
    sockets.abort(handle);
    iface.poll(Instant::from_millis(11), &mut device, &mut sockets);
    assert_eq!(sockets.get(handle).state(), tcp::State::Closed);
    let bytes = take_reply(&mut device);
    let rst = reply(&bytes);
    assert_control(&rst, LOCAL_PORT, TcpControl::Rst, Some(REMOTE_SEQ + 1));
    assert_eq!(rst.seq_number, local_seq);
    assert_eq!(sockets.get(handle).recv_queue(), 0);
    assert_old_tuple_rst(
        &mut iface,
        &mut sockets,
        &mut device,
        Instant::from_millis(12),
        REMOTE_SEQ + 1,
        local_seq,
    );
    assert_eq!(sockets.get(handle).state(), tcp::State::Closed);
}

#[test]
fn tcp_bad_checksum_dropped_without_delivery_or_ack_advance() {
    let (mut iface, mut sockets, mut device) = setup_eth();
    let (handle, local_seq) = establish(&mut iface, &mut sockets, &mut device);
    let mut bytes = packet_bytes(TcpRepr {
        payload: b"abc",
        ..segment(TcpControl::None, REMOTE_SEQ + 1, Some(local_seq))
    });
    bytes[20 + 16] ^= 1;
    device.rx_queue.push_back(wrap_eth(&bytes));
    iface.poll(Instant::ZERO, &mut device, &mut sockets);
    assert_eq!(sockets.get(handle).recv_queue(), 0);
    assert!(device.tx_queue.is_empty());

    receive(
        &mut iface,
        &mut sockets,
        &mut device,
        Instant::ZERO,
        TcpRepr {
            payload: b"abc",
            ..segment(TcpControl::None, REMOTE_SEQ + 1, Some(local_seq))
        },
    );
    assert_eq!(sockets.get(handle).recv_queue(), 3);
    let bytes = take_reply(&mut device);
    assert_eq!(reply(&bytes).ack_number, Some(REMOTE_SEQ + 4));
}

/// Owned 10.9.0.0/30 next to the interface address.
fn own_prefix(iface: &mut Interface) {
    iface.set_owned_ipv4(
        crate::iface::OwnedIpv4::new(
            &["10.9.0.0/30".parse().unwrap()],
            Ipv4Cidr::new(LOCAL_ADDR, 24),
            None,
        )
        .unwrap(),
    );
}

/// The reply's source address and TCP header, for a reply from any of our addresses.
fn reply_from(bytes: &[u8]) -> (Ipv4Address, TcpRepr<'_>) {
    let ip = Ipv4Packet::new_checked(strip_eth(bytes)).unwrap();
    assert!(ip.verify_checksum());
    assert_eq!(ip.dst_addr(), REMOTE_ADDR);
    let tcp = TcpRepr::parse(
        &TcpPacket::new_checked(ip.payload()).unwrap(),
        &ip.src_addr().into(),
        &REMOTE_ADDR.into(),
        &ChecksumCapabilities::default(),
    )
    .unwrap();
    (ip.src_addr(), tcp)
}

/// With an all-address listener, a SYN or an unknown segment to an address that is not ours
/// (a neighbour, just past the owned prefix, the subnet broadcast) gets nothing back: no
/// SYN-ACK, no RST, the listener untouched. To an owned address the SYN-ACK and the RST come
/// from that address.
#[test]
fn segments_to_unowned_addresses_get_no_reply() {
    let (mut iface, mut sockets, mut device) = setup_eth();
    own_prefix(&mut iface);
    let mut listener = socket();
    listener.listen(LOCAL_PORT).unwrap();
    let handle = sockets.add(listener);
    let unknown = segment(TcpControl::None, REMOTE_SEQ, Some(TcpSeqNumber(7)));
    for dst in [
        Ipv4Address::new(192, 168, 1, 3),
        Ipv4Address::new(10, 9, 0, 4),
        Ipv4Address::new(192, 168, 1, 255),
    ] {
        for tcp in [segment(TcpControl::Syn, REMOTE_SEQ, None), unknown] {
            device.rx_queue.push_back(wrap_eth(&packet_bytes_to(tcp, dst)));
            iface.poll(Instant::ZERO, &mut device, &mut sockets);
            assert!(device.tx_queue.is_empty(), "{dst} {:?}", tcp.control);
            assert_eq!(sockets.get(handle).state(), tcp::State::Listen);
        }
    }
    let owned = Ipv4Address::new(10, 9, 0, 3);
    device.rx_queue.push_back(wrap_eth(&packet_bytes_to(unknown, owned)));
    iface.poll(Instant::ZERO, &mut device, &mut sockets);
    let bytes = take_reply(&mut device);
    let (src, rst) = reply_from(&bytes);
    assert_eq!((src, rst.control), (owned, TcpControl::Rst));
    device.rx_queue.push_back(wrap_eth(&packet_bytes_to(
        segment(TcpControl::Syn, REMOTE_SEQ, None),
        owned,
    )));
    iface.poll(Instant::ZERO, &mut device, &mut sockets);
    let bytes = take_reply(&mut device);
    let (src, synack) = reply_from(&bytes);
    assert_eq!(src, owned);
    assert_control(&synack, LOCAL_PORT, TcpControl::Syn, Some(REMOTE_SEQ + 1));
    assert_eq!(sockets.get(handle).state(), tcp::State::SynReceived);
    assert_eq!(
        sockets.get(handle).local_endpoint(),
        Some(IpEndpoint::new(owned.into(), LOCAL_PORT))
    );
}

/// Every flow's local address is one of ours: accepted on the interface address and on an
/// owned one, connected with the default source and with an owned source. A connect from a
/// foreign address and a SYN to one create no flow.
#[test]
fn flows_only_exist_for_owned_addresses() {
    let (mut iface, mut sockets, mut device) = setup_eth();
    own_prefix(&mut iface);
    let mut listener = socket();
    listener.listen(LOCAL_PORT).unwrap();
    sockets.add(listener);
    for (dst, src_port) in [
        (LOCAL_ADDR, 50001),
        (Ipv4Address::new(10, 9, 0, 1), 50002),
        (Ipv4Address::new(192, 168, 1, 3), 50003),
    ] {
        let mut listener = socket();
        listener.listen(LOCAL_PORT).unwrap();
        sockets.add(listener);
        device.rx_queue.push_back(wrap_eth(&packet_bytes_to(
            TcpRepr { src_port, ..segment(TcpControl::Syn, REMOTE_SEQ, None) },
            dst,
        )));
        iface.poll(Instant::ZERO, &mut device, &mut sockets);
        device.tx_queue.clear();
    }
    let remote = IpEndpoint::new(REMOTE_ADDR.into(), 80);
    for (local, expected) in [
        (IpListenEndpoint { addr: None, port: 40001 }, Ok(())),
        (IpListenEndpoint::from((Ipv4Address::new(10, 9, 0, 2), 40002)), Ok(())),
        (
            IpListenEndpoint::from((Ipv4Address::new(192, 168, 1, 3), 40003)),
            Err(tcp::ConnectError::Unaddressable),
        ),
    ] {
        let handle = sockets.add(socket());
        assert_eq!(sockets.connect(handle, iface.context(), remote, local), expected);
    }
    let locals: Vec<_> = sockets
        .iter()
        .filter_map(|(_, socket)| socket.remote_endpoint().and(socket.local_endpoint()))
        .collect();
    assert_eq!(locals.len(), 4);
    for local in locals {
        assert!(iface.inner.has_ip_addr(local.addr), "flow on {local}");
    }
}

