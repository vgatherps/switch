use super::*;

#[rstest]
#[case::request(ArpOperation::Request, Ipv4Address::new(192, 168, 1, 3))]
#[case::reply(ArpOperation::Reply, Ipv4Address::new(192, 168, 1, 2))]
fn non_gratuitous_arp_ignores_cached_neighbor(
    #[case] operation: ArpOperation,
    #[case] target_protocol_addr: Ipv4Address,
) {
    let (mut iface, _, _) = setup(Medium::Ethernet);
    let peer = Ipv4Address::new(192, 168, 1, 2);
    let old_mac = EthernetAddress([4; 6]);
    let new_mac = EthernetAddress([6; 6]);
    iface
        .inner
        .neighbor_cache
        .fill(peer.into(), old_mac.into(), Instant::ZERO);
    let changes = iface.inner.neighbor_cache.changes();
    let arp = ArpRepr::EthernetIpv4 {
        operation,
        source_hardware_addr: new_mac,
        source_protocol_addr: peer,
        target_hardware_addr: EthernetAddress::BROADCAST,
        target_protocol_addr,
    };
    let mut bytes = vec![0; EthernetFrame::<&[u8]>::buffer_len(arp.buffer_len())];
    let mut frame = EthernetFrame::new_unchecked(&mut bytes);
    frame.set_src_addr(new_mac);
    frame.set_dst_addr(EthernetAddress::BROADCAST);
    frame.set_ethertype(EthernetProtocol::Arp);
    arp.emit(&mut ArpPacket::new_unchecked(frame.payload_mut()));
    let frame = EthernetFrame::new_checked(bytes.as_slice()).unwrap();
    assert_eq!(iface.inner.process_arp(Instant::ZERO, &frame), None);
    assert_eq!(
        (
            iface.inner.neighbor_cache.lookup(&peer.into(), Instant::ZERO),
            iface.inner.neighbor_cache.changes(),
        ),
        (NeighborAnswer::Found(old_mac.into()), changes)
    );
}

#[rstest]
#[case(ArpOperation::Request)]
#[case(ArpOperation::Reply)]
fn garp_updates_cached_neighbor(#[case] operation: ArpOperation) {
    let (mut iface, _, _) = setup(Medium::Ethernet);
    let peer = Ipv4Address::new(192, 168, 1, 2);
    let old_mac = EthernetAddress([4; 6]);
    let new_mac = EthernetAddress([6; 6]);
    iface
        .inner
        .neighbor_cache
        .fill(peer.into(), old_mac.into(), Instant::ZERO);
    let arp = ArpRepr::EthernetIpv4 {
        operation,
        source_hardware_addr: new_mac,
        source_protocol_addr: peer,
        target_hardware_addr: new_mac,
        target_protocol_addr: peer,
    };
    let mut bytes = vec![0; EthernetFrame::<&[u8]>::buffer_len(arp.buffer_len())];
    let mut frame = EthernetFrame::new_unchecked(&mut bytes);
    frame.set_src_addr(new_mac);
    frame.set_dst_addr(EthernetAddress::BROADCAST);
    frame.set_ethertype(EthernetProtocol::Arp);
    arp.emit(&mut ArpPacket::new_unchecked(frame.payload_mut()));
    let frame = EthernetFrame::new_checked(bytes.as_slice()).unwrap();
    assert_eq!(iface.inner.process_arp(Instant::ZERO, &frame), None);
    assert_eq!(
        iface.inner.neighbor_cache.lookup(&peer.into(), Instant::ZERO),
        NeighborAnswer::Found(new_mac.into())
    );
}

fn connect_unresolved_peer(
    iface: &mut Interface,
    sockets: &mut TcpSet<'static>,
    peer: Ipv4Address,
    port: u16,
) {
    use crate::socket::tcp;

    let mut socket = tcp::Socket::test_socket(64, 64);
    socket
        .connect(
            iface.context(),
            (peer, 65000),
            (Ipv4Address::new(192, 168, 1, 1), port),
        )
        .unwrap();
    sockets.add(socket);
}

fn assert_arp_request(bytes: &[u8], peer: Ipv4Address) {
    let frame = EthernetFrame::new_checked(bytes).unwrap();
    let local_hw = EthernetAddress([2; 6]);
    assert_eq!(frame.src_addr(), local_hw);
    assert_eq!(frame.dst_addr(), EthernetAddress::BROADCAST);
    assert_eq!(frame.ethertype(), EthernetProtocol::Arp);
    assert_eq!(
        ArpRepr::parse(&ArpPacket::new_checked(frame.payload()).unwrap()).unwrap(),
        ArpRepr::EthernetIpv4 {
            operation: ArpOperation::Request,
            source_hardware_addr: local_hw,
            source_protocol_addr: Ipv4Address::new(192, 168, 1, 1),
            target_hardware_addr: EthernetAddress::BROADCAST,
            target_protocol_addr: peer,
        }
    );
}

#[test]
fn same_peer_rate_limited() {
    let (mut iface, mut sockets, mut device) = setup(Medium::Ethernet);
    let peer = Ipv4Address::new(192, 168, 1, 2);
    connect_unresolved_peer(&mut iface, &mut sockets, peer, 1234);
    iface.poll_egress(Instant::ZERO, &mut device, &mut sockets);
    assert_eq!(device.tx_queue.len(), 1);
    assert_arp_request(&device.tx_queue.pop_front().unwrap(), peer);

    connect_unresolved_peer(&mut iface, &mut sockets, peer, 1235);
    iface.poll_egress(Instant::from_millis(100), &mut device, &mut sockets);
    assert!(device.tx_queue.is_empty());
    iface.poll_egress(Instant::from_millis(999), &mut device, &mut sockets);
    assert!(device.tx_queue.is_empty());
    iface.poll_egress(Instant::from_millis(1_000), &mut device, &mut sockets);
    assert_eq!(device.tx_queue.len(), 1);
    assert_arp_request(&device.tx_queue.pop_front().unwrap(), peer);
}

#[test]
fn garp_request_resolves_pending_neighbor() {
    let (mut iface, mut sockets, mut device) = setup(Medium::Ethernet);
    let peer = Ipv4Address::new(192, 168, 1, 2);
    let peer_mac = EthernetAddress([4; 6]);
    connect_unresolved_peer(&mut iface, &mut sockets, peer, 1234);
    iface.poll_egress(Instant::ZERO, &mut device, &mut sockets);
    assert_eq!(device.tx_queue.len(), 1);
    assert_arp_request(&device.tx_queue.pop_front().unwrap(), peer);
    let timestamp = Instant::from_millis(100);
    assert_eq!(
        iface.inner.neighbor_cache.lookup(&peer.into(), timestamp),
        NeighborAnswer::RateLimited
    );
    let changes = iface.inner.neighbor_cache.changes();
    let arp = ArpRepr::EthernetIpv4 {
        operation: ArpOperation::Request,
        source_hardware_addr: peer_mac,
        source_protocol_addr: peer,
        target_hardware_addr: EthernetAddress::BROADCAST,
        target_protocol_addr: peer,
    };
    let mut bytes = vec![0; EthernetFrame::<&[u8]>::buffer_len(arp.buffer_len())];
    let mut frame = EthernetFrame::new_unchecked(&mut bytes);
    frame.set_src_addr(peer_mac);
    frame.set_dst_addr(EthernetAddress::BROADCAST);
    frame.set_ethertype(EthernetProtocol::Arp);
    arp.emit(&mut ArpPacket::new_unchecked(frame.payload_mut()));
    device.rx_queue.push_back(bytes);
    assert_eq!(
        iface.poll_ingress_single(timestamp, &mut device, &mut sockets),
        PollIngressSingleResult::SocketStateChanged
    );
    assert!(device.rx_queue.is_empty());
    assert!(device.tx_queue.is_empty());
    assert_eq!(
        iface.inner.neighbor_cache.lookup(&peer.into(), timestamp),
        NeighborAnswer::Found(peer_mac.into())
    );
    assert_eq!(iface.inner.neighbor_cache.changes(), changes + 1);
    iface.poll_egress(timestamp, &mut device, &mut sockets);
    assert_eq!(device.tx_queue.len(), 1);
    let bytes = device.tx_queue.pop_front().unwrap();
    let frame = EthernetFrame::new_checked(bytes.as_slice()).unwrap();
    assert_eq!(frame.dst_addr(), peer_mac);
    assert_eq!(frame.ethertype(), EthernetProtocol::Ipv4);
    let ip = Ipv4Packet::new_checked(frame.payload()).unwrap();
    assert_eq!(ip.dst_addr(), peer);
    assert_eq!(ip.next_header(), IpProtocol::Tcp);
    let tcp = TcpPacket::new_checked(ip.payload()).unwrap();
    assert!(tcp.syn());
}

mod stale_neighbors {
    use super::*;
    use crate::iface::SocketHandle;
    use crate::socket::tcp;
    use crate::tests::TestingDevice;

    const LOCAL: Ipv4Address = Ipv4Address::new(192, 168, 1, 1);
    const PEER: Ipv4Address = Ipv4Address::new(192, 168, 1, 2);
    const LOCAL_MAC: EthernetAddress = EthernetAddress([2; 6]);
    const PEER_MAC: EthernetAddress = EthernetAddress([4; 6]);

    struct LimitedDevice {
        inner: TestingDevice,
        tx_left: Option<usize>,
    }

    impl Device for LimitedDevice {
        type RxToken<'a> = <TestingDevice as Device>::RxToken<'a>;
        type TxToken<'a> = <TestingDevice as Device>::TxToken<'a>;
        type FrameToken<'a> = <TestingDevice as Device>::FrameToken<'a>;

        fn capabilities(&self) -> DeviceCapabilities {
            self.inner.capabilities()
        }

        fn receive(&mut self, now: Instant) -> Option<Self::RxToken<'_>> {
            self.inner.receive(now)
        }

        fn transmit(&mut self, now: Instant) -> Option<Self::TxToken<'_>> {
            if let Some(left) = &mut self.tx_left {
                if *left == 0 {
                    return None;
                }
                *left = left.checked_sub(1).expect("TX token count underflow");
            }
            self.inner.transmit(now)
        }

        fn transmit_frame(&mut self, now: Instant) -> Option<Self::FrameToken<'_>> {
            if let Some(left) = &mut self.tx_left {
                if *left == 0 {
                    return None;
                }
                *left = left.checked_sub(1).expect("TX token count underflow");
            }
            self.inner.transmit_frame(now)
        }
    }

    struct Connection {
        iface: Interface,
        sockets: TcpSet<'static>,
        device: LimitedDevice,
        handle: SocketHandle,
        seq: TcpSeqNumber,
    }

    impl Connection {
        fn new() -> Self {
            let (iface, sockets, device) = setup(Medium::Ethernet);
            Self::establish(iface, sockets, device)
        }

        fn establish(
            iface: Interface,
            mut sockets: TcpSet<'static>,
            device: TestingDevice,
        ) -> Self {
            let socket = tcp::Socket::test_socket(64, 64);
            let handle = sockets.add(socket);
            let mut conn = Self {
                iface,
                sockets,
                device: LimitedDevice {
                    inner: device,
                    tx_left: None,
                },
                handle,
                seq: TcpSeqNumber(0),
            };
            conn.arp_reply(0);
            conn.sockets.connect(handle, conn.iface.context(), (PEER, 65000), (LOCAL, 1234))
                .unwrap();
            conn.egress(0);
            let bytes = conn.device.inner.tx_queue.pop_front().unwrap();
            let eth = EthernetFrame::new_checked(&bytes).unwrap();
            let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
            let syn = TcpPacket::new_checked(ip.payload()).unwrap();
            assert!(syn.syn());
            conn.seq = syn.seq_number() + 1;
            assert!(conn.device.inner.tx_queue.is_empty());
            let tcp = TcpRepr {
                src_port: 65000,
                dst_port: 1234,
                control: TcpControl::Syn,
                seq_number: TcpSeqNumber(100),
                ack_number: Some(conn.seq),
                window_len: 4096,
                window_scale: None,
                max_seg_size: Some(512),
                sack_permitted: false,
                sack_ranges: [None; 3],
                timestamp: None,
                payload: &[],
            };
            let ip = Ipv4Repr {
                src_addr: PEER,
                dst_addr: LOCAL,
                next_header: IpProtocol::Tcp,
                payload_len: tcp.buffer_len(),
                hop_limit: 64,
            };
            let caps = ChecksumCapabilities::default();
            let mut bytes =
                vec![0; EthernetFrame::<&[u8]>::buffer_len(ip.buffer_len() + tcp.buffer_len())];
            let mut eth = EthernetFrame::new_unchecked(&mut bytes);
            eth.set_src_addr(PEER_MAC);
            eth.set_dst_addr(LOCAL_MAC);
            eth.set_ethertype(EthernetProtocol::Ipv4);
            ip.emit(&mut Ipv4Packet::new_unchecked(eth.payload_mut()), &caps);
            tcp.emit(
                &mut TcpPacket::new_unchecked(&mut eth.payload_mut()[ip.buffer_len()..]),
                &PEER.into(),
                &LOCAL.into(),
                &caps,
            );
            conn.ingress(0, bytes);
            assert_eq!(conn.sockets.get(handle).state(), tcp::State::Established);
            // The timelines retransmit at 1 s after the first unacknowledged send; seeded after
            // the handshake, whose 0 µs RTT sample would otherwise set the 50 ms floor.
            conn.sockets.get_mut(handle).seed_rto(crate::time::Duration::from_millis(1_000));
            conn.egress(0);
            conn.take_data(&[], 0);
            assert!(conn.device.inner.tx_queue.is_empty());
            assert!(conn.sockets.item_at_mut(0).unwrap().meta.next_hop.is_some());
            conn
        }

        fn ingress(&mut self, millis: i64, bytes: Vec<u8>) {
            self.device.inner.rx_queue.push_back(bytes);
            assert_eq!(
                self.iface.poll_ingress_single(
                    Instant::from_millis(millis),
                    &mut self.device,
                    &mut self.sockets,
                ),
                PollIngressSingleResult::SocketStateChanged
            );
            assert!(self.device.inner.rx_queue.is_empty());
            assert!(self.device.inner.tx_queue.is_empty());
        }

        fn arp_reply(&mut self, millis: i64) {
            let arp = ArpRepr::EthernetIpv4 {
                operation: ArpOperation::Reply,
                source_hardware_addr: PEER_MAC,
                source_protocol_addr: PEER,
                target_hardware_addr: LOCAL_MAC,
                target_protocol_addr: LOCAL,
            };
            let mut bytes = vec![0; EthernetFrame::<&[u8]>::buffer_len(arp.buffer_len())];
            let mut eth = EthernetFrame::new_unchecked(&mut bytes);
            eth.set_src_addr(PEER_MAC);
            eth.set_dst_addr(LOCAL_MAC);
            eth.set_ethertype(EthernetProtocol::Arp);
            arp.emit(&mut ArpPacket::new_unchecked(eth.payload_mut()));
            self.ingress(millis, bytes);
        }

        fn egress(&mut self, millis: i64) {
            self.iface.poll_egress(
                Instant::from_millis(millis),
                &mut self.device,
                &mut self.sockets,
            );
        }

        fn send(&mut self, millis: i64, data: &[u8]) {
            assert_eq!(
                self.sockets.get_mut(self.handle).send_slice(data),
                Ok(data.len())
            );
            self.egress(millis);
        }

        fn take_data(&mut self, payload: &[u8], offset: usize) {
            let bytes = self
                .device
                .inner
                .tx_queue
                .pop_front()
                .expect("missing TCP frame");
            let eth = EthernetFrame::new_checked(&bytes).unwrap();
            assert_eq!(eth.ethertype(), EthernetProtocol::Ipv4);
            assert_eq!((eth.src_addr(), eth.dst_addr()), (LOCAL_MAC, PEER_MAC));
            let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
            assert_eq!((ip.src_addr(), ip.dst_addr()), (LOCAL, PEER));
            assert!(ip.verify_checksum());
            let tcp = TcpRepr::parse(
                &TcpPacket::new_checked(ip.payload()).unwrap(),
                &LOCAL.into(),
                &PEER.into(),
                &ChecksumCapabilities::default(),
            )
            .unwrap();
            assert_eq!((tcp.src_port, tcp.dst_port), (1234, 65000));
            assert_eq!(tcp.seq_number, self.seq + offset);
            assert_eq!(tcp.ack_number, Some(TcpSeqNumber(101)));
            assert_eq!(
                tcp.control,
                if payload.is_empty() {
                    TcpControl::None
                } else {
                    TcpControl::Psh
                }
            );
            assert_eq!(tcp.payload, payload);
        }

    }

    #[test]
    fn garp_changes_tcp_template_destination() {
        let mut conn = Connection::new();
        conn.send(1, b"a");
        conn.take_data(b"a", 0);
        assert!(
            conn.sockets
                .item_at_mut(0)
                .unwrap()
                .meta
                .tcp_template
                .is_some()
        );
        assert_eq!(
            conn.sockets.item_at_mut(0).unwrap().meta.next_hop,
            Some((conn.iface.inner.neighbor_cache.changes(), PEER_MAC))
        );
        let new_mac = EthernetAddress([6; 6]);
        let arp = ArpRepr::EthernetIpv4 {
            operation: ArpOperation::Reply,
            source_hardware_addr: new_mac,
            source_protocol_addr: PEER,
            target_hardware_addr: new_mac,
            target_protocol_addr: PEER,
        };
        let mut bytes = vec![0; EthernetFrame::<&[u8]>::buffer_len(arp.buffer_len())];
        let mut frame = EthernetFrame::new_unchecked(&mut bytes);
        frame.set_src_addr(new_mac);
        frame.set_dst_addr(EthernetAddress::BROADCAST);
        frame.set_ethertype(EthernetProtocol::Arp);
        arp.emit(&mut ArpPacket::new_unchecked(frame.payload_mut()));
        conn.ingress(2, bytes);
        conn.send(3, b"b");
        let bytes = conn
            .device
            .inner
            .tx_queue
            .pop_front()
            .expect("missing TCP frame");
        let frame = EthernetFrame::new_checked(bytes.as_slice()).unwrap();
        assert_eq!(frame.dst_addr(), new_mac);
        let ip = Ipv4Packet::new_checked(frame.payload()).unwrap();
        let tcp = TcpPacket::new_checked(ip.payload()).unwrap();
        assert_eq!(tcp.payload(), b"b");
        assert_eq!(tcp.seq_number(), conn.seq + 1);
        assert_generic_frame(&mut conn.iface, &bytes);
        assert!(conn.device.inner.tx_queue.is_empty());
    }

}

#[rstest]
#[case(Medium::Ethernet)]
#[cfg(feature = "auto-icmp-echo-reply")]
fn test_unicast_echo_reply(#[case] medium: Medium) {
    let (mut iface, mut sockets, _) = setup(medium);
    let data = [0x5a; 57];
    let icmp = Icmpv4Repr::EchoRequest {
        ident: 0x1234,
        seq_no: 0xabcd,
        data: &data,
    };
    let ip = Ipv4Repr {
        src_addr: Ipv4Address::new(127, 0, 0, 2),
        dst_addr: iface.ipv4_addr().unwrap(),
        next_header: IpProtocol::Icmp,
        hop_limit: 31,
        payload_len: icmp.buffer_len(),
    };
    let caps = ChecksumCapabilities::default();
    let mut bytes = vec![0; ip.buffer_len() + ip.payload_len];
    ip.emit(&mut Ipv4Packet::new_unchecked(&mut bytes[..]), &caps);
    icmp.emit(
        &mut Icmpv4Packet::new_unchecked(&mut bytes[ip.buffer_len()..]),
        &caps,
    );
    let expected_icmp = Icmpv4Repr::EchoReply {
        ident: 0x1234,
        seq_no: 0xabcd,
        data: &data,
    };
    let expected_ip = Ipv4Repr {
        src_addr: ip.dst_addr,
        dst_addr: ip.src_addr,
        next_header: IpProtocol::Icmp,
        hop_limit: 64,
        payload_len: expected_icmp.buffer_len(),
    };
    assert_eq!(
        iface.inner.process_ipv4(
            &mut sockets,
            PacketMeta::default(),
            &Ipv4Packet::new_checked(&bytes[..]).unwrap(),
            None,
        ),
        Some(Packet::new_ipv4(expected_ip, IpPayload::Icmpv4(expected_icmp)))
    );
}

#[rstest]
#[case(Medium::Ethernet)]
#[cfg(feature = "auto-icmp-echo-reply")]
fn test_broadcast_echo_no_reply(#[case] medium: Medium) {
    let (mut iface, mut sockets, _) = setup(medium);
    let data = [0x5a; 57];
    let icmp = Icmpv4Repr::EchoRequest {
        ident: 0x1234,
        seq_no: 0xabcd,
        data: &data,
    };
    let caps = ChecksumCapabilities::default();
    for dst_addr in [
        Ipv4Address::new(192, 168, 1, 255),
        Ipv4Address::BROADCAST,
        Ipv4Address::new(224, 0, 0, 1),
    ] {
        let ip = Ipv4Repr {
            src_addr: Ipv4Address::new(192, 168, 1, 2),
            dst_addr,
            next_header: IpProtocol::Icmp,
            hop_limit: 64,
            payload_len: icmp.buffer_len(),
        };
        let mut bytes = vec![0; ip.buffer_len() + ip.payload_len];
        ip.emit(&mut Ipv4Packet::new_unchecked(&mut bytes[..]), &caps);
        icmp.emit(
            &mut Icmpv4Packet::new_unchecked(&mut bytes[ip.buffer_len()..]),
            &caps,
        );
        assert_eq!(
            iface.inner.process_ipv4(
                &mut sockets,
                PacketMeta::default(),
                &Ipv4Packet::new_checked(&bytes[..]).unwrap(),
                None,
            ),
            None,
            "echo request to {dst_addr} must not get a reply"
        );
    }
}

#[test]
fn ingress_releases_each_frame_once() {
    use core::cell::Cell;
    use std::collections::VecDeque;
    use std::rc::Rc;

    use crate::phy::RxBuf;
    use crate::socket::tcp;
    use crate::tests::TestingDevice;

    struct CountingRxToken(RxBuf);

    impl RxToken for CountingRxToken {
        fn into_buf(self) -> RxBuf {
            self.0
        }
    }

    struct CountingDevice {
        inner: TestingDevice,
        queue: VecDeque<CountingRxToken>,
    }

    impl Device for CountingDevice {
        type RxToken<'a> = CountingRxToken;
        type TxToken<'a> = crate::tests::TxToken<'a>;
        type FrameToken<'a> = crate::tests::FrameToken<'a>;

        fn capabilities(&self) -> DeviceCapabilities {
            self.inner.capabilities()
        }

        fn receive(&mut self, _timestamp: Instant) -> Option<Self::RxToken<'_>> {
            self.queue.pop_front()
        }

        fn transmit(&mut self, timestamp: Instant) -> Option<Self::TxToken<'_>> {
            self.inner.transmit(timestamp)
        }

        fn transmit_frame(&mut self, timestamp: Instant) -> Option<Self::FrameToken<'_>> {
            self.inner.transmit_frame(timestamp)
        }
    }

    let (mut iface, mut sockets, inner) = setup(Medium::Ethernet);
    let local_ip = Ipv4Address::new(192, 168, 1, 1);
    let remote_ip = Ipv4Address::new(192, 168, 1, 2);
    let local_hw = EthernetAddress([2; 6]);
    let remote_hw = EthernetAddress([0x52, 0x54, 0, 0, 0, 1]);
    let arp = ArpRepr::EthernetIpv4 {
        operation: ArpOperation::Request,
        source_hardware_addr: remote_hw,
        source_protocol_addr: remote_ip,
        target_hardware_addr: EthernetAddress::default(),
        target_protocol_addr: local_ip,
    };
    let mut arp_bytes = vec![0; EthernetFrame::<&[u8]>::header_len() + arp.buffer_len()];
    let mut frame = EthernetFrame::new_unchecked(&mut arp_bytes);
    EthernetRepr {
        src_addr: remote_hw,
        dst_addr: EthernetAddress::BROADCAST,
        ethertype: EthernetProtocol::Arp,
    }
    .emit(&mut frame);
    arp.emit(&mut ArpPacket::new_unchecked(frame.payload_mut()));

    let syn = TcpRepr {
        src_port: 65000,
        dst_port: 1234,
        control: TcpControl::Syn,
        seq_number: TcpSeqNumber(100),
        ack_number: None,
        window_len: 64,
        window_scale: None,
        max_seg_size: None,
        sack_permitted: false,
        sack_ranges: [None; 3],
        timestamp: None,
        payload: &[],
    };
    let ip = Ipv4Repr {
        src_addr: remote_ip,
        dst_addr: local_ip,
        next_header: IpProtocol::Tcp,
        payload_len: syn.buffer_len(),
        hop_limit: 64,
    };
    let eth = EthernetRepr {
        src_addr: remote_hw,
        dst_addr: local_hw,
        ethertype: EthernetProtocol::Ipv4,
    };
    let mut syn_bytes = vec![0; eth.buffer_len() + ip.buffer_len() + syn.buffer_len()];
    let mut frame = EthernetFrame::new_unchecked(&mut syn_bytes);
    eth.emit(&mut frame);
    let mut packet = Ipv4Packet::new_unchecked(frame.payload_mut());
    let caps = ChecksumCapabilities::default();
    ip.emit(&mut packet, &caps);
    syn.emit(
        &mut TcpPacket::new_unchecked(packet.payload_mut()),
        &remote_ip.into(),
        &local_ip.into(),
        &caps,
    );

    let releases = [Rc::new(Cell::new(0)), Rc::new(Cell::new(0))];
    let queue = [arp_bytes, syn_bytes]
        .into_iter()
        .zip(&releases)
        .map(|(bytes, releases)| CountingRxToken(RxBuf::counted_frame(bytes, 0, releases.clone())))
        .collect();
    let mut device = CountingDevice {
        inner,
        queue: VecDeque::new(),
    };
    let mut listener = tcp::Socket::test_socket(64, 64);
    listener.listen(1234).unwrap();
    let handle = sockets.add(listener);

    iface.poll(Instant::ZERO, &mut device, &mut sockets);
    device.inner.tx_queue.clear();
    device.queue = queue;
    iface.poll(Instant::ZERO, &mut device, &mut sockets);
    for releases in &releases {
        assert_eq!(releases.get(), 1);
    }
    assert!(device.queue.is_empty());
    assert_eq!(device.inner.tx_queue.len(), 2);
    assert_eq!(sockets.get(handle).state(), tcp::State::SynReceived);

    let arp_reply = device.inner.tx_queue.pop_front().unwrap();
    let frame = EthernetFrame::new_checked(arp_reply.as_slice()).unwrap();
    assert_eq!(frame.src_addr(), local_hw);
    assert_eq!(frame.dst_addr(), remote_hw);
    assert_eq!(frame.ethertype(), EthernetProtocol::Arp);
    assert_eq!(
        ArpRepr::parse(&ArpPacket::new_checked(frame.payload()).unwrap()).unwrap(),
        ArpRepr::EthernetIpv4 {
            operation: ArpOperation::Reply,
            source_hardware_addr: local_hw,
            source_protocol_addr: local_ip,
            target_hardware_addr: remote_hw,
            target_protocol_addr: remote_ip,
        }
    );

    let syn_ack = device.inner.tx_queue.pop_front().unwrap();
    let frame = EthernetFrame::new_checked(syn_ack.as_slice()).unwrap();
    assert_eq!(frame.src_addr(), local_hw);
    assert_eq!(frame.dst_addr(), remote_hw);
    assert_eq!(frame.ethertype(), EthernetProtocol::Ipv4);
    let ip_packet = Ipv4Packet::new_checked(frame.payload()).unwrap();
    let ip = Ipv4Repr::parse(&ip_packet, &caps).unwrap();
    assert_eq!(ip.src_addr, local_ip);
    assert_eq!(ip.dst_addr, remote_ip);
    assert_eq!(ip.next_header, IpProtocol::Tcp);
    let tcp_packet = TcpPacket::new_checked(ip_packet.payload()).unwrap();
    let tcp = TcpRepr::parse(&tcp_packet, &local_ip.into(), &remote_ip.into(), &caps).unwrap();
    assert_eq!(tcp.src_port, 1234);
    assert_eq!(tcp.dst_port, 65000);
    assert_eq!(tcp.control, TcpControl::Syn);
    assert_eq!(tcp.ack_number, Some(TcpSeqNumber(101)));
    assert!(tcp.payload.is_empty());
    assert_generic_frame(&mut iface, &syn_ack);
}

use crate::wire::ipv4::HEADER_LEN;
const CHECKSUM_SRC: Ipv4Address = Ipv4Address::new(127, 0, 0, 2);
const CHECKSUM_DST: Ipv4Address = Ipv4Address::new(127, 0, 0, 1);

/// IPv4 packet CHECKSUM_SRC -> CHECKSUM_DST with correct header checksum.
fn ipv4_packet_bytes(next_header: IpProtocol, payload: &[u8]) -> Vec<u8> {
    let repr = Ipv4Repr {
        src_addr: CHECKSUM_SRC,
        dst_addr: CHECKSUM_DST,
        next_header,
        payload_len: payload.len(),
        hop_limit: 64,
    };
    let mut bytes = vec![0u8; repr.buffer_len() + payload.len()];
    repr.emit(
        &mut Ipv4Packet::new_unchecked(&mut bytes[..]),
        &ChecksumCapabilities::default(),
    );
    bytes[repr.buffer_len()..].copy_from_slice(payload);
    bytes
}

/// Unicast echo request with valid IPv4 and ICMP checksums.
#[cfg(feature = "auto-icmp-echo-reply")]
fn icmp_echo_request_bytes() -> Vec<u8> {
    let icmp = Icmpv4Repr::EchoRequest {
        ident: 0x1234,
        seq_no: 0xabcd,
        data: &[0x5a; 57],
    };
    let mut bytes = vec![0u8; icmp.buffer_len()];
    icmp.emit(
        &mut Icmpv4Packet::new_unchecked(&mut bytes[..]),
        &ChecksumCapabilities::default(),
    );
    ipv4_packet_bytes(IpProtocol::Icmp, &bytes)
}

fn corrupt_ipv4_checksum(bytes: &mut [u8]) {
    let mut packet = Ipv4Packet::new_unchecked(bytes);
    let checksum = packet.checksum();
    packet.set_checksum(checksum ^ 1);
    assert!(!packet.verify_checksum());
}

/// Protocol of the stack's reply to `bytes` received with `meta`; `None` when dropped.
fn ipv4_reply_protocol(meta: PacketMeta, bytes: &[u8]) -> Option<IpProtocol> {
    let (mut iface, mut sockets, _device) = setup(Medium::Ethernet);
    iface
        .inner
        .process_ipv4(
            &mut sockets,
            meta,
            &Ipv4Packet::new_unchecked(bytes),
            None,
        )
        .map(|reply| reply.ip_repr().next_header())
}

/// SYN to a port with no socket: when accepted, the stack answers with RST.
fn tcp_syn_bytes() -> Vec<u8> {
    let tcp = TcpRepr {
        src_port: 4242,
        dst_port: 4243,
        control: TcpControl::Syn,
        seq_number: TcpSeqNumber(0),
        ack_number: None,
        window_len: 256,
        window_scale: None,
        max_seg_size: None,
        sack_permitted: false,
        sack_ranges: [None, None, None],
        timestamp: None,
        payload: &[],
    };
    let mut tcp_bytes = vec![0u8; tcp.buffer_len()];
    tcp.emit(
        &mut TcpPacket::new_unchecked(&mut tcp_bytes[..]),
        &CHECKSUM_SRC.into(),
        &CHECKSUM_DST.into(),
        &ChecksumCapabilities::default(),
    );
    ipv4_packet_bytes(IpProtocol::Tcp, &tcp_bytes)
}

fn ipv4_ethernet_reply(bytes: &[u8]) -> bool {
    let (mut iface, mut sockets, _device) = setup(Medium::Ethernet);
    let mut eth_bytes = vec![0u8; EthernetFrame::<&[u8]>::buffer_len(bytes.len())];
    let mut frame = EthernetFrame::new_unchecked(&mut eth_bytes[..]);
    frame.set_dst_addr(iface.inner.hardware_addr.ethernet_or_panic());
    frame.set_src_addr(EthernetAddress([0x52, 0x54, 0x00, 0x00, 0x00, 0x00]));
    frame.set_ethertype(EthernetProtocol::Ipv4);
    frame.payload_mut().copy_from_slice(bytes);
    iface
        .inner
        .process_ethernet(
            &mut sockets,
            PacketMeta::default(),
            frame.into_inner(),
            None,
        )
        .is_some()
}

#[rstest]
#[case::ethernet(ipv4_ethernet_reply, &[0, 1, 19])]
fn malformed_ipv4_lengths_dropped(
    #[case] reply: fn(&[u8]) -> bool,
    #[case] truncated_lengths: &[usize],
) {
    let good = tcp_syn_bytes();
    assert!(reply(&good));

    for &len in truncated_lengths {
        assert!(!reply(&good[..len]), "IPv4 buffer length {len}");
    }

    let mut bytes = good.clone();
    let mut packet = Ipv4Packet::new_unchecked(&mut bytes[..]);
    packet.set_header_len(16);
    packet.fill_checksum();
    assert!(!reply(&bytes), "IPv4 IHL 4");

    let mut bytes = good.clone();
    // Fill the checksum before truncating the 60-byte header.
    bytes.resize(60, 0);
    let mut packet = Ipv4Packet::new_unchecked(&mut bytes[..]);
    packet.set_header_len(60);
    packet.fill_checksum();
    bytes.truncate(good.len());
    assert!(!reply(&bytes), "IPv4 IHL 15 exceeds the buffer");

    for total_len in [19, good.len() as u16 + 1] {
        let mut bytes = good.clone();
        let mut packet = Ipv4Packet::new_unchecked(&mut bytes[..]);
        packet.set_total_len(total_len);
        packet.fill_checksum();
        assert!(!reply(&bytes), "IPv4 total length {total_len}");
    }
}

fn corrupt_tcp_checksum(bytes: &mut [u8]) {
    let mut packet = TcpPacket::new_unchecked(&mut bytes[HEADER_LEN..]);
    let checksum = packet.checksum();
    packet.set_checksum(checksum ^ 1);
    assert!(!packet.verify_checksum(&CHECKSUM_SRC.into(), &CHECKSUM_DST.into()));
}

#[test]
#[cfg(feature = "auto-icmp-echo-reply")]
fn meta_verified_accepts_corrupt_checksum_ipv4() {
    let mut bytes = icmp_echo_request_bytes();
    corrupt_ipv4_checksum(&mut bytes);
    let meta = PacketMeta {
        ipv4_checksum_verified: true,
        ..PacketMeta::default()
    };
    assert_eq!(ipv4_reply_protocol(meta, &bytes), Some(IpProtocol::Icmp));
}

/// The IPv4 header flag does not vouch for the TCP checksum.
#[test]
fn meta_unverified_drops_corrupt_checksum_tcp() {
    let mut bytes = tcp_syn_bytes();
    corrupt_tcp_checksum(&mut bytes);
    let meta = PacketMeta {
        ipv4_checksum_verified: true,
        ..PacketMeta::default()
    };
    assert_eq!(ipv4_reply_protocol(meta, &bytes), None);
}

