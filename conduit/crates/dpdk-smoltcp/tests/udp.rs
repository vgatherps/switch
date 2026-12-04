mod stack_udp {
    use std::ffi::c_void;
    use std::ptr::null_mut;

    use switch_test_kit::pair::{self, Side};
    use switch_test_kit::ring_port::RingPort;
    use switch_test_kit::{wire, with_eal};
    use dpdk_smoltcp::smoltcp::phy::ChecksumCapabilities;
    use dpdk_smoltcp::smoltcp::time::Instant;
    use dpdk_smoltcp::smoltcp::wire::{
        EthernetFrame, EthernetProtocol, EthernetRepr, IpEndpoint, IpProtocol, Ipv4Cidr, Ipv4Packet,
        Ipv4Repr, UdpPacket, UdpRepr,
    };
    use dpdk_smoltcp::{
        rx_reserve, AddUdpError, Port, PortError, Stack, StackConfig, UdpConfig,
        DEFAULT_NEIGHBOR_CAPACITY,
    };
    use switch_dpdk_sys::dpdk_raw_ring_enqueue_burst;

    const T0: Instant = pair::T0;
    const PORT: u16 = 1234;
    const PEER_PORT: u16 = 4321;

    fn config(max_udp_sockets: usize) -> StackConfig<'static> {
        StackConfig {
            ethernet: Side::A.mac(),
            ipv4: Ipv4Cidr::new(Side::A.ip(), 24),
            gateway: None,
            paths: &[],
            owned_ipv4: &[],
            random_seed: 1,
            neighbor_capacity: DEFAULT_NEIGHBOR_CAPACITY,
            max_sockets: 2,
            max_udp_sockets,
            rx_staging: 8,
            tx_pending: 8,
        }
    }

    fn new_stack(port: Port, max_udp_sockets: usize) -> Stack {
        match Stack::new(port, config(max_udp_sockets), T0) {
            Ok(stack) => stack,
            Err((_, error)) => panic!("{error}"),
        }
    }

    fn udp_config(port: u16, rx_queue: usize) -> UdpConfig {
        UdpConfig {
            port,
            local_addr: None,
            rx_queue,
            tx_checksum: true,
            broadcast: false,
        }
    }

    fn from_peer(src_port: u16, payload: &[u8]) -> Vec<u8> {
        let caps = ChecksumCapabilities::default();
        let udp = UdpRepr {
            src_port,
            dst_port: PORT,
        };
        let eth = EthernetRepr {
            src_addr: Side::B.mac(),
            dst_addr: Side::A.mac(),
            ethertype: EthernetProtocol::Ipv4,
        };
        let ip = Ipv4Repr {
            src_addr: Side::B.ip(),
            dst_addr: Side::A.ip(),
            next_header: IpProtocol::Udp,
            payload_len: udp.header_len() + payload.len(),
            hop_limit: 64,
        };
        let mut bytes = vec![0; eth.buffer_len() + ip.buffer_len() + ip.payload_len];
        let mut frame = EthernetFrame::new_unchecked(&mut bytes);
        eth.emit(&mut frame);
        let mut packet = Ipv4Packet::new_unchecked(frame.payload_mut());
        ip.emit(&mut packet, &caps);
        udp.emit(
            &mut UdpPacket::new_unchecked(packet.payload_mut()),
            &Side::B.ip().into(),
            &Side::A.ip().into(),
            payload.len(),
            |buffer| buffer.copy_from_slice(payload),
            &caps,
        );
        bytes
    }

    fn finish(fixture: RingPort, stack: Stack) {
        assert!(fixture.take_tx().is_empty());
        let port = stack.into_port();
        assert_eq!(fixture.in_use(), (0, 0));
        port.try_close().unwrap();
        fixture.close();
    }

    #[switch_test_support::pinned_test]
    fn udp_rx_payload_points_into_rx_mbuf() {
        with_eal(|eal| {
            let fixture = RingPort::new("udpaddr", 16, 16);
            let mut stack = new_stack(fixture.open(eal), 1);
            let handle = stack.add_udp(udp_config(PORT, 2)).unwrap();
            let bytes = from_peer(PEER_PORT, b"mbuf payload");
            let packet = wire::copy_into(fixture.rx_pool(), &bytes);
            let (start, end, payload_addr) = unsafe {
                let mbuf = &*packet;
                let start = mbuf.buf_addr as usize;
                let end = start.checked_add(usize::from(mbuf.buf_len())).unwrap();
                let payload_addr = (mbuf.data_ptr() as usize).checked_add(14 + 20 + 8).unwrap();
                (start, end, payload_addr)
            };
            let raw = [packet.cast::<c_void>()];
            let queued =
                unsafe { dpdk_raw_ring_enqueue_burst(fixture.rx_ring(), raw.as_ptr(), 1, null_mut()) };
            if queued != 1 {
                unsafe { switch_dpdk_sys::dpdk_raw_pktmbuf_free(packet) };
            }
            assert_eq!(queued, 1);
            let turn = stack.turn(T0, 8).unwrap();
            assert_eq!((turn.rx_received, turn.rx_processed), (1, 1));
            let datagram = stack.udp_mut(&handle).recv().unwrap();
            let address = datagram.payload().as_ptr() as usize;
            assert!(address >= start);
            assert!(address.checked_add(datagram.payload().len()).unwrap() <= end);
            assert_eq!(address, payload_addr);
            assert_eq!(datagram.payload(), b"mbuf payload");
            assert_eq!(
                datagram.src(),
                IpEndpoint::new(Side::B.ip().into(), PEER_PORT)
            );
            assert_eq!(datagram.dst_addr(), Side::A.ip());
            assert_eq!(stack.udp(&handle).rx_queued(), 0);
            drop(datagram);
            finish(fixture, stack);
        });
    }

    #[switch_test_support::pinned_test]
    fn held_datagrams_make_try_close_refuse_then_succeed() {
        with_eal(|eal| {
            let fixture = RingPort::new("udpclose", 16, 16);
            let mut stack = new_stack(fixture.open(eal), 1);
            let handle = stack.add_udp(udp_config(PORT, 2)).unwrap();
            fixture.inject(&[
                from_peer(PEER_PORT, b"held"),
                from_peer(PEER_PORT, b"queued"),
            ]);
            stack.turn(T0, 8).unwrap();
            let datagram = stack.udp_mut(&handle).recv().unwrap();
            let port = stack.into_port();
            assert_eq!(fixture.in_use(), (1, 0));
            let (port, error) = port.try_close().unwrap_err();
            assert_eq!(error, PortError::OutstandingBuffers { rx: 1, tx: 0, frame: 0 });
            assert_eq!(datagram.payload(), b"held");
            drop(datagram);
            assert_eq!(fixture.in_use(), (0, 0));
            port.try_close().unwrap();
            fixture.close();
        });
    }

    #[switch_test_support::pinned_test]
    fn removed_socket_held_datagrams_keep_rx_mbufs_until_dropped() {
        with_eal(|eal| {
            let fixture = RingPort::new("udprm", 16, 16);
            let mut port_config = fixture.config();
            let reserve = rx_reserve(
                port_config.rx_descriptors,
                port_config.rx_burst,
                8,
                port_config.rx_pool.cache_size,
            );
            port_config.rx_pool.count = u32::try_from(reserve + 6).unwrap();
            let mut stack = new_stack(fixture.open_with(eal, port_config), 1);
            let old = stack.add_udp(udp_config(PORT, 6)).unwrap();
            fixture.inject(&[
                from_peer(PEER_PORT, b"held"),
                from_peer(PEER_PORT, b"queued"),
            ]);
            stack.turn(T0, 8).unwrap();
            let first = stack.udp_mut(&old).recv().unwrap();
            stack.remove_udp(old);
            assert_eq!(fixture.in_use().0, 1);
            let replacement = stack.add_udp(udp_config(PORT, 5)).unwrap();
            fixture.inject(&[from_peer(PEER_PORT, b"second")]);
            stack.turn(T0, 8).unwrap();
            let second = stack.udp_mut(&replacement).recv().unwrap();
            stack.remove_udp(replacement);
            assert_eq!(fixture.in_use().0, 2);
            for (held, datagram) in [(2, first), (1, second)] {
                let udp = stack.add_udp(udp_config(PORT, 6)).unwrap();
                stack.remove_udp(udp);
                assert_eq!(fixture.in_use().0, held);
                drop(datagram);
                assert_eq!(fixture.in_use().0, held - 1);
            }
            let udp = stack.add_udp(udp_config(PORT, 6)).unwrap();
            stack.remove_udp(udp);
            let tcp = stack.add_tcp(pair::tcp_socket_sized(4096)).unwrap();
            stack.remove_tcp(tcp);
            finish(fixture, stack);
        });
    }

    #[switch_test_support::pinned_test]
    fn port_in_use_and_full_refused() {
        with_eal(|eal| {
            let fixture = RingPort::new("udpfull", 16, 16);
            let mut stack = new_stack(fixture.open(eal), 0);
            assert_eq!(stack.add_udp(udp_config(PORT, 1)).unwrap_err(), AddUdpError::Full);
            finish(fixture, stack);

            let fixture = RingPort::new("udpbind", 16, 16);
            let mut stack = new_stack(fixture.open(eal), 1);
            assert!(matches!(
                stack.add_udp(udp_config(0, 1)),
                Err(AddUdpError::InvalidConfig(_))
            ));
            assert!(matches!(
                stack.add_udp(udp_config(PORT, 0)),
                Err(AddUdpError::InvalidConfig(_))
            ));
            let handle = stack.add_udp(udp_config(PORT, 2)).unwrap();
            assert_eq!(
                stack.add_udp(udp_config(PORT, 2)).unwrap_err(),
                AddUdpError::PortInUse
            );
            assert_eq!(
                stack.add_udp(udp_config(PORT + 1, 2)).unwrap_err(),
                AddUdpError::Full
            );
            assert_eq!(stack.udp(&handle).config(), &udp_config(PORT, 2));
            stack.remove_udp(handle);
            let _replacement = stack.add_udp(udp_config(PORT + 1, 2)).unwrap();
            finish(fixture, stack);
        });
    }

    #[switch_test_support::pinned_test]
    fn connected_socket_drops_other_peer() {
        with_eal(|eal| {
            let fixture = RingPort::new("udppeer", 16, 16);
            let mut stack = new_stack(fixture.open(eal), 1);
            let handle = stack.add_udp(udp_config(PORT, 2)).unwrap();
            let peer = IpEndpoint::new(Side::B.ip().into(), PEER_PORT);
            stack.udp_mut(&handle).connect(peer).unwrap();
            fixture.inject(&[
                from_peer(PEER_PORT + 1, b"other"),
                from_peer(PEER_PORT, b"peer"),
            ]);
            stack.turn(T0, 8).unwrap();
            assert_eq!(fixture.in_use().0, 1);
            let datagram = stack.udp_mut(&handle).recv().unwrap();
            assert_eq!(datagram.src(), peer);
            assert_eq!(datagram.payload(), b"peer");
            assert!(stack.udp_mut(&handle).recv().is_none());
            drop(datagram);
            finish(fixture, stack);
        });
    }
}

mod udp_frames {
    // `Stack::udp_send_frame` on net_ring: wire bytes of unique and shared
    // frames, every refusal before the device, and broadcast of one frame to
    // many sockets. Mbuf metadata and refcounts are checked in-crate
    // (src/device_tests.rs, `udp_*frame*`).

    use dpdk_smoltcp::smoltcp::iface::PathMtu;
    use dpdk_smoltcp::smoltcp::phy::ImmutableFrame;
    use dpdk_smoltcp::smoltcp::time::Instant;
    use dpdk_smoltcp::smoltcp::wire::{
        ArpOperation, EthernetAddress, EthernetFrame, EthernetProtocol, IpEndpoint, Ipv4Address,
        Ipv4Cidr, Ipv4Packet, UdpPacket,
    };
    use dpdk_smoltcp::{
        Port, Stack, StackConfig, UdpConfig, UdpHandle, UdpSendError, UdpSendFrameError,
        DEFAULT_NEIGHBOR_CAPACITY,
    };
    use switch_test_kit::ring_port::{arp, RingPort};
    use switch_test_kit::with_eal;

    const T: Instant = Instant::from_millis_const(10);
    const MAC: EthernetAddress = EthernetAddress([0x02, 0, 0, 0, 0, 0x01]);
    const IP: Ipv4Address = Ipv4Address::new(10, 0, 0, 1);
    const PEER_MAC: EthernetAddress = EthernetAddress([0x02, 0, 0, 0, 0, 0x02]);
    const PEER: Ipv4Address = Ipv4Address::new(10, 0, 0, 2);
    /// Path MTU 1000 to this on-link host: payloads above 972 are TooLarge.
    const NARROW: Ipv4Address = Ipv4Address::new(10, 0, 0, 3);
    const PATHS: [PathMtu; 1] = [PathMtu {
        prefix: Ipv4Cidr::new(NARROW, 32),
        mtu: 1000,
    }];
    const PORT: u16 = 49152;
    const PEER_PORT: u16 = 80;

    fn config(max_udp_sockets: usize) -> StackConfig<'static> {
        StackConfig {
            max_udp_sockets,
            ethernet: MAC,
            ipv4: Ipv4Cidr::new(IP, 24),
            gateway: None,
            paths: &PATHS,
            owned_ipv4: &[],
            random_seed: 1,
            neighbor_capacity: DEFAULT_NEIGHBOR_CAPACITY,
            max_sockets: 1,
            rx_staging: 8,
            tx_pending: 8,
        }
    }

    fn stack(port: Port, max_udp_sockets: usize) -> Stack {
        match Stack::new(port, config(max_udp_sockets), T) {
            Ok(stack) => stack,
            Err((_, error)) => panic!("{error}"),
        }
    }

    fn add_udp(stack: &mut Stack, port: u16) -> UdpHandle {
        stack
            .add_udp(UdpConfig {
                port,
                local_addr: None,
                rx_queue: 1,
                tx_checksum: true,
                broadcast: false,
            })
            .unwrap()
    }

    /// The peer's ARP reply, taken by `stack`.
    fn resolve_peer(fixture: &RingPort, stack: &mut Stack) {
        fixture.inject(&[arp(ArpOperation::Reply, MAC, (PEER_MAC, PEER), (MAC, IP))]);
        let turn = stack.receive(T, 8).unwrap();
        assert_eq!((turn.rx_processed, turn.tx_accepted), (1, 0));
    }

    fn frame(stack: &mut Stack, payload: &[u8]) -> ImmutableFrame {
        let mut frame = stack.tx_frame().unwrap();
        frame.as_mut()[..payload.len()].copy_from_slice(payload);
        frame.truncate(payload.len());
        frame.freeze()
    }

    fn peer(port: u16) -> Option<IpEndpoint> {
        Some(IpEndpoint::new(PEER.into(), port))
    }

    /// A datagram from `src_port` to the peer carrying `payload`, with a valid UDP checksum.
    fn assert_datagram(bytes: &[u8], src_port: u16, payload: &[u8]) {
        let eth = EthernetFrame::new_checked(bytes).unwrap();
        assert_eq!(
            (eth.src_addr(), eth.dst_addr(), eth.ethertype()),
            (MAC, PEER_MAC, EthernetProtocol::Ipv4)
        );
        let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
        assert!(ip.verify_checksum());
        assert_eq!((ip.src_addr(), ip.dst_addr()), (IP, PEER));
        let udp = UdpPacket::new_checked(ip.payload()).unwrap();
        assert_eq!((udp.src_port(), udp.dst_port()), (src_port, PEER_PORT));
        assert_eq!(udp.payload(), payload);
        assert_ne!(udp.checksum(), 0);
        assert!(udp.verify_checksum(&IP.into(), &PEER.into()));
    }

    fn sent(stack: &mut Stack) -> usize {
        stack.flush().unwrap().tx_accepted
    }

    /// The ring is empty; after the Stack releases its spare TX packet every pool
    /// is back to zero and each object returned once.
    fn finish(fixture: RingPort, stack: Stack) {
        assert!(fixture.take_tx().is_empty());
        assert_eq!(fixture.frame_in_use(), 0);
        let port = stack.into_port();
        assert_eq!(fixture.in_use(), (0, 0));
        fixture.assert_returned_exactly_once();
        port.try_close().unwrap();
        fixture.close();
    }

    #[switch_test_support::pinned_test]
    fn udp_send_frame_reaches_wire_like_udp_send() {
        with_eal(|eal| {
            let fixture = RingPort::new("udpfr_wire", 16, 16);
            let mut stack = stack(fixture.open(eal), 1);
            let handle = add_udp(&mut stack, PORT);
            resolve_peer(&fixture, &mut stack);
            for len in [0, 1, 64, 1472] {
                let payload: Vec<u8> = (0..len).map(|i| (i % 253) as u8).collect();
                stack.udp_send(&handle, peer(PEER_PORT), &payload).unwrap();
                assert_eq!(sent(&mut stack), 1);
                let copied = fixture.take_tx();
                assert_datagram(&copied[0], PORT, &payload);
                for _ in 0..2 {
                    let frame = frame(&mut stack, &payload);
                    assert!(stack.udp_send_frame(&handle, peer(PEER_PORT), frame).is_ok());
                    assert_eq!(fixture.frame_in_use(), 1);
                    assert_eq!(sent(&mut stack), 1);
                    assert_eq!(fixture.take_tx(), copied);
                    assert_eq!(fixture.frame_in_use(), 0);
                }
                let kept = frame(&mut stack, &payload);
                assert!(stack.udp_send_frame(&handle, peer(PEER_PORT), kept.clone()).is_ok());
                assert_eq!(sent(&mut stack), 1);
                assert_eq!(fixture.take_tx(), copied);
                assert_eq!(fixture.frame_in_use(), 1);
                assert_eq!(kept.as_ref(), payload);
                drop(kept);
                assert_eq!(fixture.frame_in_use(), 0);
            }
            finish(fixture, stack);
        });
    }

    #[track_caller]
    fn refused(
        stack: &mut Stack,
        handle: &UdpHandle,
        to: Option<IpEndpoint>,
        frame: ImmutableFrame,
        error: UdpSendFrameError,
    ) -> ImmutableFrame {
        let payload = frame.as_ref().to_vec();
        match stack.udp_send_frame(handle, to, frame) {
            Ok(()) => panic!("send succeeded"),
            Err((frame, got)) => {
                assert_eq!(got, error);
                assert_eq!(frame.as_ref(), payload);
                frame
            }
        }
    }

    #[switch_test_support::pinned_test]
    fn udp_send_frame_refusals_return_frame_and_send_nothing() {
        with_eal(|eal| {
            let fixture = RingPort::new("udpfr_ref", 16, 16);
            let other_fixture = RingPort::new("udpfr_oth", 16, 16);
            let mut stack = stack(fixture.open(eal), 2);
            let mut other = stack_other(other_fixture.open(eal));
            let handle = add_udp(&mut stack, PORT);
            let connected = add_udp(&mut stack, PORT + 1);
            stack
                .udp_mut(&connected)
                .connect(IpEndpoint::new(PEER.into(), PEER_PORT))
                .unwrap();
            resolve_peer(&fixture, &mut stack);

            let foreign = frame(&mut other, b"foreign");
            let foreign = refused(&mut stack, &handle, peer(PEER_PORT), foreign, UdpSendFrameError::Foreign);
            assert_eq!(other_fixture.frame_in_use(), 1);
            drop(foreign);

            let udp = UdpSendFrameError::Udp;
            let mut kept = frame(&mut stack, b"kept");
            kept = refused(&mut stack, &handle, None, kept, udp(UdpSendError::NoDestination));
            kept = refused(&mut stack, &connected, peer(PEER_PORT + 1), kept, udp(UdpSendError::PeerMismatch));
            kept = refused(&mut stack, &handle, Some(IpEndpoint::new(IP.into(), PEER_PORT)), kept, udp(UdpSendError::Unaddressable));
            kept = refused(&mut stack, &handle, peer(0), kept, udp(UdpSendError::Unaddressable));
            let narrow = Some(IpEndpoint::new(NARROW.into(), PEER_PORT));
            let mut big = frame(&mut stack, &[7; 973]);
            big = refused(&mut stack, &handle, narrow, big, udp(UdpSendError::TooLarge));
            let off_subnet = Some(IpEndpoint::new(Ipv4Address::new(192, 0, 2, 1).into(), PEER_PORT));
            kept = refused(&mut stack, &handle, off_subnet, kept, udp(UdpSendError::NoRoute));
            assert_eq!(stack.flush().unwrap().tx_accepted, 0);
            assert!(fixture.take_tx().is_empty());
            assert_eq!(fixture.frame_in_use(), 2);
            drop((kept, big));
            finish(fixture, stack);
            finish(other_fixture, other);
        });
    }

    fn stack_other(port: Port) -> Stack {
        let config = StackConfig {
            ethernet: EthernetAddress([0x02, 0, 0, 0, 0, 0x09]),
            ipv4: Ipv4Cidr::new(Ipv4Address::new(10, 0, 0, 9), 24),
            ..config(0)
        };
        match Stack::new(port, config, T) {
            Ok(stack) => stack,
            Err((_, error)) => panic!("{error}"),
        }
    }

    #[switch_test_support::pinned_test]
    fn udp_broadcast_one_frame_to_eight_sockets() {
        const N: usize = 8;
        with_eal(|eal| {
            let fixture = RingPort::new("udpfr_bc", 16, 16);
            let mut stack = stack(fixture.open(eal), N);
            let handles: Vec<_> = (0..N).map(|i| add_udp(&mut stack, PORT + i as u16)).collect();
            resolve_peer(&fixture, &mut stack);
            let payload = b"one payload, eight sockets";
            let frame = frame(&mut stack, payload);
            let tx_before = fixture.in_use().1;
            for handle in &handles {
                assert!(stack.udp_send_frame(handle, peer(PEER_PORT), frame.clone()).is_ok());
            }
            assert_eq!(fixture.frame_in_use(), 1 + N as u32);
            assert_eq!(sent(&mut stack), N);
            assert_eq!(fixture.in_use().1, tx_before);
            let wire = fixture.take_tx();
            assert_eq!(wire.len(), N);
            for (i, bytes) in wire.iter().enumerate() {
                assert_datagram(bytes, PORT + i as u16, payload);
            }
            assert_eq!(fixture.frame_in_use(), 1);
            assert_eq!(fixture.in_use(), (0, tx_before));
            assert_eq!(frame.as_ref(), payload);
            drop(frame);
            finish(fixture, stack);
        });
    }
}

mod udp_pair {
    use switch_test_kit::pair::drain_bytes;
    use switch_test_kit::pair::{self, Pair, Side};
    use switch_test_kit::ring_port::arp;
    use switch_test_kit::with_eal;
    use dpdk_smoltcp::smoltcp::phy::ChecksumCapabilities;
    use dpdk_smoltcp::smoltcp::time::Instant;
    use dpdk_smoltcp::smoltcp::wire::{
        ArpOperation, EthernetAddress, EthernetFrame, EthernetProtocol, IpEndpoint, IpProtocol,
        Ipv4Address, Ipv4Cidr, Ipv4Packet, Ipv4Repr, UdpPacket,
    };
    use dpdk_smoltcp::{
        frame_reserve, tx_reserve, Eal, Stack, UdpConfig, UdpHandle,
        UdpSendError,
    };

    const PORT: u16 = 1234;
    const BURST: usize = 32;

    fn new_pair(eal: &Eal, names: [&str; 2]) -> (Pair, [UdpHandle; 2]) {
        // net_ring's TX descriptors are its 128-slot TX ring.
        new_pair_with_tx_pool(eal, names, tx_reserve(128, pair::config(Side::A).tx_pending) as u32)
    }

    fn new_pair_with_tx_pool(eal: &Eal, names: [&str; 2], tx_pool: u32) -> (Pair, [UdpHandle; 2]) {
        new_pair_owning(eal, names, tx_pool, &[])
    }

    /// `new_pair_with_tx_pool` with B also owning `b_owned`.
    fn new_pair_owning(
        eal: &Eal,
        names: [&str; 2],
        tx_pool: u32,
        b_owned: &[Ipv4Cidr],
    ) -> (Pair, [UdpHandle; 2]) {
        let configs = [Side::A, Side::B].map(|side| dpdk_smoltcp::StackConfig {
            max_udp_sockets: 2,
            owned_ipv4: if side == Side::B { b_owned } else { &[] },
            ..pair::config(side)
        });
        let mut pair = Pair::with_ports(eal, names, configs, pair::T0, 128, |side, port| {
            port.rx_burst = u16::try_from(BURST).unwrap();
            port.tx_burst = u16::try_from(BURST).unwrap();
            port.rx_pool.count = 255;
            port.tx_pool.count = tx_pool;
            // One 4 KiB TCP socket for `udp_tcp_share_pending_in_call_order`.
            port.frame_pool.count = pair::pool_count(
                frame_reserve(port.tx_descriptors, configs[side.index()].tx_pending),
                pair::windows(port.mtu, [4096]),
            );
        });
        let handles =
            [&mut pair.a, &mut pair.b].map(|stack| stack.add_udp(udp_config(true, false)).unwrap());
        (pair, handles)
    }

    fn udp_config(tx_checksum: bool, broadcast: bool) -> UdpConfig {
        UdpConfig {
            port: PORT,
            local_addr: None,
            rx_queue: BURST,
            tx_checksum,
            broadcast,
        }
    }

    fn endpoint(side: Side) -> IpEndpoint {
        IpEndpoint::new(side.ip().into(), PORT)
    }

    fn resolve(pair: &mut Pair, handle: &UdpHandle) {
        assert_eq!(
            pair.a
                .udp_send(handle, Some(endpoint(Side::B)), &[0]),
            Err(UdpSendError::NeighborPending)
        );
        pair.round(|_, _| {});
        pair.round(|_, _| {});
    }

    fn recv(stack: &mut Stack, handle: &UdpHandle, src: IpEndpoint, payload: &[u8]) {
        let datagram = stack.udp_mut(handle).recv().unwrap();
        assert_eq!(datagram.src(), src);
        assert_eq!(datagram.payload(), payload);
        drop(datagram);
    }

    fn ip(frame: &[u8]) -> Ipv4Packet<&[u8]> {
        let eth = EthernetFrame::new_checked(frame).unwrap();
        assert_eq!(eth.ethertype(), EthernetProtocol::Ipv4);
        let packet = Ipv4Packet::new_checked(&frame[14..]).unwrap();
        Ipv4Repr::parse(&packet, &ChecksumCapabilities::default()).unwrap();
        packet
    }

    #[switch_test_support::pinned_test]
    fn ipv4_fragment_dropped() {
        with_eal(|eal| {
            let (mut pair, handles) = new_pair(eal, ["udpfraga", "udpfragb"]);
            resolve(&mut pair, &handles[0]);
            pair.a
                .udp_send(&handles[0], Some(endpoint(Side::B)), b"payload!")
                .unwrap();
            assert_eq!(pair.a.flush().unwrap().tx_accepted, 1);
            let mut frames = Vec::new();
            assert_eq!(
                pair.drain_tx(Side::A, |frame| frames.push(frame.to_vec())),
                1
            );
            let mut ip = Ipv4Packet::new_unchecked(&mut frames[0][14..]);
            ip.set_more_frags(true);
            ip.fill_checksum();
            pair.inject(Side::B, &frames);
            assert_eq!(pair.b.receive(pair::T0, BURST).unwrap().rx_processed, 1);
            assert!(pair.b.udp_mut(&handles[1]).recv().is_none());
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn first_send_arps_then_succeeds() {
        with_eal(|eal| {
            let (mut pair, handles) = new_pair(eal, ["udpfa", "udpfb"]);
            assert_eq!(
                pair.a.udp_send(&handles[0], Some(endpoint(Side::B)), b"hello"),
                Err(UdpSendError::NeighborPending)
            );
            assert_eq!(pair.a.flush().unwrap().tx_accepted, 1);
            assert_eq!(
                pair.a_to_b.forward_with(|frame| {
                    assert_eq!(
                        frame,
                        arp(
                            ArpOperation::Request,
                            EthernetAddress::BROADCAST,
                            (Side::A.mac(), Side::A.ip()),
                            (EthernetAddress::BROADCAST, Side::B.ip())
                        )
                    );
                }),
                1
            );
            pair.b.receive(pair::T0, BURST).unwrap();
            assert_eq!(
                pair.b_to_a.forward_with(|frame| {
                    assert_eq!(
                        frame,
                        arp(
                            ArpOperation::Reply,
                            Side::A.mac(),
                            (Side::B.mac(), Side::B.ip()),
                            (Side::A.mac(), Side::A.ip())
                        )
                    );
                }),
                1
            );
            pair.a.receive(pair::T0, BURST).unwrap();
            let mut frame = pair.a.tx_frame().unwrap();
            frame.as_mut()[..5].copy_from_slice(b"hello");
            frame.truncate(5);
            let frame = frame.freeze();
            assert!(pair.a.udp_send_frame(&handles[0], Some(endpoint(Side::B)), frame).is_ok());
            pair.round(|_, _| {});
            recv(&mut pair.b, &handles[1], endpoint(Side::A), b"hello");
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn udp_tcp_share_pending_in_call_order() {
        with_eal(|eal| {
            let (mut pair, udp) = new_pair(eal, ["udporda", "udpordb"]);
            let (tcp, _) = pair::establish(&mut pair, Side::A);
            for (tcp_payload, udp_payload) in [(b"t1", b"u1"), (b"t2", b"u2"), (b"t3", b"u3")] {
                assert_eq!(pair.a.tcp_mut(&tcp[0]).send_slice(tcp_payload), Ok(2));
                assert_eq!(
                    pair.a.send().unwrap().tx_accepted,
                    if tcp_payload == b"t1" { 1 } else { 2 }
                );
                pair.a
                    .udp_send(&udp[0], Some(endpoint(Side::B)), udp_payload)
                    .unwrap();
            }
            assert_eq!(pair.a.flush().unwrap().tx_accepted, 1);
            let mut frames = Vec::new();
            assert_eq!(
                pair.drain_tx(Side::A, |frame| frames.push(frame.to_vec())),
                6
            );
            for (index, frame) in frames.iter().enumerate() {
                let sequence = u8::try_from(index / 2 + 1).unwrap() + b'0';
                if index % 2 == 0 {
                    assert_eq!(pair::segment(frame, Side::A).payload, [b't', sequence]);
                } else {
                    let packet = ip(frame);
                    assert_eq!(packet.next_header(), IpProtocol::Udp);
                    assert_eq!(
                        UdpPacket::new_checked(packet.payload()).unwrap().payload(),
                        [b'u', sequence]
                    );
                }
            }
            pair.inject(Side::B, &frames);
            assert_eq!(pair.b.receive(pair::T0, BURST).unwrap().rx_processed, 6);
            for payload in [b"u1", b"u2", b"u3"] {
                recv(&mut pair.b, &udp[1], endpoint(Side::A), payload);
            }
            let received = drain_bytes(pair.b.tcp_mut(&tcp[1])).unwrap();
            assert_eq!(received.len(), 6);
            assert_eq!(&received, b"t1t2t3");
            pair.round(|_, _| {});
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn one_way_stream_across_neighbor_expiry() {
        with_eal(|eal| {
            let (mut pair, handles) = new_pair(eal, ["udpexpa", "udpexpb"]);
            resolve(&mut pair, &handles[0]);
            pair.a
                .udp_send(&handles[0], Some(endpoint(Side::B)), &[0])
                .unwrap();
            pair.round(|dir, frame| {
                assert_eq!(dir, Side::A.dir());
                assert_eq!(ip(frame).next_header(), IpProtocol::Udp);
            });
            recv(&mut pair.b, &handles[1], endpoint(Side::A), &[0]);
            let mut replies = Vec::new();
            // One probe at expiry. B's reply is held back, and the entry stays usable past 63 s.
            let mut probes = 0;
            for (sequence, offset) in [60_001, 60_501, 61_001, 62_001, 63_001, 64_001]
                .into_iter()
                .enumerate()
            {
                let now = Instant::from_millis(pair::T0.total_millis().checked_add(offset).unwrap());
                pair.a.receive(now, BURST).unwrap();
                let payload = [u8::try_from(sequence + 1).unwrap()];
                assert_eq!(
                    pair.a
                        .udp_send(&handles[0], Some(endpoint(Side::B)), &payload),
                    Ok(())
                );
                pair.a.flush().unwrap();
                let mut datagrams = 0;
                let mut requests = 0;
                pair.a_to_b.forward_with(|frame| {
                    let eth = EthernetFrame::new_checked(frame).unwrap();
                    match eth.ethertype() {
                        EthernetProtocol::Arp => {
                            assert_eq!(
                                frame,
                                arp(
                                    ArpOperation::Request,
                                    EthernetAddress::BROADCAST,
                                    (Side::A.mac(), Side::A.ip()),
                                    (EthernetAddress::BROADCAST, Side::B.ip())
                                )
                            );
                            requests += 1;
                        }
                        EthernetProtocol::Ipv4 => {
                            let packet = ip(frame);
                            assert_eq!(packet.next_header(), IpProtocol::Udp);
                            assert_eq!(
                                UdpPacket::new_checked(packet.payload()).unwrap().payload(),
                                payload
                            );
                            datagrams += 1;
                        }
                        protocol => panic!("unexpected protocol {protocol:?}"),
                    }
                });
                assert_eq!(datagrams, 1);
                assert_eq!(requests, usize::from(sequence == 0));
                probes += requests;
                pair.b.receive(now, BURST).unwrap();
                recv(&mut pair.b, &handles[1], endpoint(Side::A), &payload);
                assert_eq!(
                    pair.drain_tx(Side::B, |frame| {
                        assert_eq!(
                            frame,
                            arp(
                                ArpOperation::Reply,
                                Side::A.mac(),
                                (Side::B.mac(), Side::B.ip()),
                                (Side::A.mac(), Side::A.ip())
                            )
                        );
                        replies.push(frame.to_vec());
                    }),
                    requests
                );
            }
            assert_eq!(probes, 1);
            pair.inject(Side::A, &replies);
            let now = Instant::from_millis(pair::T0.total_millis().checked_add(64_002).unwrap());
            assert_eq!(pair.a.receive(now, BURST).unwrap().rx_processed, 1);
            pair.a
                .udp_send(&handles[0], Some(endpoint(Side::B)), &[6])
                .unwrap();
            assert_eq!(pair.a.flush().unwrap().tx_accepted, 1);
            assert_eq!(
                pair.a_to_b.forward_with(|frame| {
                    assert_eq!(ip(frame).next_header(), IpProtocol::Udp);
                }),
                1
            );
            pair.b.receive(now, BURST).unwrap();
            recv(&mut pair.b, &handles[1], endpoint(Side::A), &[6]);
            assert_eq!(
                pair.drain_tx(Side::B, |_| panic!("B must send only ARP replies")),
                0
            );
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn bound_socket_receives_and_sends_on_its_address() {
        const SECOND: Ipv4Address = Ipv4Address::new(10, 0, 0, 9);
        with_eal(|eal| {
            let tx_pool = tx_reserve(128, pair::config(Side::A).tx_pending) as u32;
            let (mut pair, [a, all]) = new_pair_owning(eal, ["udpbnda", "udpbndb"], tx_pool, &[Ipv4Cidr::new(SECOND, 32)]);
            let bound = pair
                .b
                .add_udp(UdpConfig { local_addr: Some(SECOND), ..udp_config(true, false) })
                .unwrap();
            let second = IpEndpoint::new(SECOND.into(), PORT);
            assert_eq!(pair.a.udp_send(&a, Some(second), &[0]), Err(UdpSendError::NeighborPending));
            pair.round(|_, _| {});
            pair.round(|_, _| {});
            resolve(&mut pair, &a);
            for (to, payload) in [(second, &b"to second"[..]), (endpoint(Side::B), b"to b")] {
                pair.a.udp_send(&a, Some(to), payload).unwrap();
                pair.round(|_, _| {});
            }
            let datagram = pair.b.udp_mut(&bound).recv().unwrap();
            assert_eq!((datagram.payload(), datagram.dst_addr()), (&b"to second"[..], SECOND));
            drop(datagram);
            assert!(pair.b.udp_mut(&bound).recv().is_none());
            let datagram = pair.b.udp_mut(&all).recv().unwrap();
            assert_eq!((datagram.payload(), datagram.dst_addr()), (&b"to b"[..], Side::B.ip()));
            drop(datagram);
            assert!(pair.b.udp_mut(&all).recv().is_none());
            for (handle, src) in [(&bound, SECOND), (&all, Side::B.ip())] {
                pair.b.udp_send(handle, Some(endpoint(Side::A)), b"reply").unwrap();
                let mut sources = Vec::new();
                pair.round(|_, frame| sources.push(ip(frame).src_addr()));
                assert_eq!(sources, [src]);
                // A takes it in on its next turn
                pair.round(|_, _| {});
                recv(&mut pair.a, &a, IpEndpoint::new(src.into(), PORT), b"reply");
            }
            assert_eq!(pair.close(), 0);
        });
    }

}

mod udp_routes {
    use switch_test_kit::pair::{self, Pair, Side};
    
    use switch_test_kit::ring_port::arp;
    use switch_test_kit::with_eal;
    use dpdk_smoltcp::smoltcp::phy::ChecksumCapabilities;
    use dpdk_smoltcp::smoltcp::time::Instant;
    use dpdk_smoltcp::smoltcp::wire::{
        ArpOperation, EthernetAddress, EthernetFrame, EthernetProtocol, IpEndpoint,
        IpProtocol, Ipv4Address, Ipv4Cidr, Ipv4Packet, Ipv4Repr, UdpPacket,
    };
    use dpdk_smoltcp::{
        tx_reserve, Eal, StackConfig, UdpConfig, UdpHandle, UdpSendError, UdpSendFrameError,
    };

    const PORT: u16 = 1234;
    const PEER_PORT: u16 = 4321;
    const PEER: Ipv4Address = Ipv4Address::new(198, 51, 100, 7);
    const BURST: usize = 32;
    const PEERS: usize = 256;

    fn new_pair(eal: &Eal, gateway: Option<Ipv4Address>, capacity: usize) -> (Pair, UdpHandle) {
        let configs = [
            StackConfig {
                ipv4: Ipv4Cidr::new(Side::A.ip(), 16),
                gateway,
                neighbor_capacity: capacity,
                max_udp_sockets: 1,
                ..pair::config(Side::A)
            },
            pair::config(Side::B),
        ];
        let mut pair = Pair::with_ports(
            eal,
            ["udprta", "udprtb"],
            configs,
            pair::T0,
            128,
            |_, port| {
                port.rx_burst = u16::try_from(BURST).unwrap();
                port.tx_burst = u16::try_from(BURST).unwrap();
                port.rx_pool.count = 255;
                port.tx_pool.count = tx_reserve(port.tx_descriptors, pair::config(Side::A).tx_pending) as u32;
            },
        );
        let handle = pair
            .a
            .add_udp(UdpConfig {
                port: PORT,
                local_addr: None,
                rx_queue: BURST,
                tx_checksum: true,
                broadcast: false,
            })
            .unwrap();
        (pair, handle)
    }

    fn endpoint(ip: Ipv4Address) -> IpEndpoint {
        IpEndpoint::new(ip.into(), PEER_PORT)
    }

    fn now(offset: i64) -> Instant {
        Instant::from_millis(
            pair::T0
                .total_millis()
                .checked_add(offset)
                .expect("time overflow"),
        )
    }

    fn request(ip: Ipv4Address) -> Vec<u8> {
        arp(
            ArpOperation::Request,
            EthernetAddress::BROADCAST,
            (Side::A.mac(), Side::A.ip()),
            (EthernetAddress::BROADCAST, ip),
        )
    }

    fn reply(ip: Ipv4Address, mac: EthernetAddress) -> Vec<u8> {
        arp(
            ArpOperation::Reply,
            Side::A.mac(),
            (mac, ip),
            (Side::A.mac(), Side::A.ip()),
        )
    }

    fn resolve_gateway(pair: &mut Pair, handle: &UdpHandle) {
        assert_eq!(
            pair.a.udp_send(handle, Some(endpoint(PEER)), &[0]),
            Err(UdpSendError::NeighborPending)
        );
        assert_eq!(pair.a.flush().unwrap().tx_accepted, 1);
        assert_eq!(
            pair.drain_tx(Side::A, |frame| assert_eq!(frame, request(Side::B.ip()))),
            1
        );
        pair.inject(Side::A, &[reply(Side::B.ip(), Side::B.mac())]);
        assert_eq!(pair.a.receive(pair::T0, BURST).unwrap().rx_processed, 1);
    }

    fn assert_datagram(frame: &[u8], dst: Ipv4Address, mac: EthernetAddress, payload: &[u8]) {
        let eth = EthernetFrame::new_checked(frame).unwrap();
        assert_eq!(
            (eth.src_addr(), eth.dst_addr(), eth.ethertype()),
            (Side::A.mac(), mac, EthernetProtocol::Ipv4)
        );
        let caps = ChecksumCapabilities::default();
        let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
        let repr = Ipv4Repr::parse(&ip, &caps).unwrap();
        assert_eq!(
            (repr.src_addr, repr.dst_addr, repr.next_header),
            (Side::A.ip(), dst, IpProtocol::Udp)
        );
        let udp = UdpPacket::new_checked(ip.payload()).unwrap();
        assert_eq!((udp.src_port(), udp.dst_port()), (PORT, PEER_PORT));
        assert_eq!(udp.payload(), payload);
        assert_ne!(udp.checksum(), 0);
        assert!(udp.verify_checksum(&Side::A.ip().into(), &dst.into()));
    }

    #[switch_test_support::pinned_test]
    fn off_subnet_send_uses_gateway_mac() {
        with_eal(|eal| {
            let (mut pair, handle) = new_pair(eal, Some(Side::B.ip()), PEERS);
            resolve_gateway(&mut pair, &handle);
            for dst in [PEER, Ipv4Address::new(203, 0, 113, 8)] {
                pair.a
                    .udp_send(&handle, Some(endpoint(dst)), b"remote")
                    .unwrap();
                assert_eq!(pair.a.flush().unwrap().tx_accepted, 1);
                assert_eq!(
                    pair.drain_tx(Side::A, |frame| {
                        assert_datagram(frame, dst, Side::B.mac(), b"remote");
                    }),
                    1
                );
            }
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn off_subnet_without_gateway_no_route() {
        with_eal(|eal| {
            let (mut pair, handle) = new_pair(eal, None, PEERS);
            let mut frame = pair.a.tx_frame().unwrap();
            frame.as_mut()[..6].copy_from_slice(b"remote");
            frame.truncate(6);
            let frame = frame.freeze();
            let (frame, error) = pair.a.udp_send_frame(&handle, Some(endpoint(PEER)), frame).unwrap_err();
            assert_eq!(error, UdpSendFrameError::Udp(UdpSendError::NoRoute));
            assert_eq!(frame.as_ref(), b"remote");
            drop(frame);
            assert_eq!(
                pair.a.udp_send(&handle, Some(endpoint(PEER)), b"remote"),
                Err(UdpSendError::NoRoute)
            );
            let flushed = pair.a.flush().unwrap();
            assert_eq!((flushed.tx_accepted, flushed.tx_pending), (0, 0));
            assert_eq!(
                pair.drain_tx(Side::A, |_| panic!("no route must not send")),
                0
            );
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn gateway_stale_keeps_sending() {
        with_eal(|eal| {
            let (mut pair, handle) = new_pair(eal, Some(Side::B.ip()), PEERS);
            resolve_gateway(&mut pair, &handle);
            // One probe at expiry; the gateway answers it only at 64 s and the stream never stops.
            let mut probes = 0;
            for offset in [0, 59_999, 60_000, 60_500, 61_000, 62_000, 63_000, 64_000] {
                pair.a.receive(now(offset), BURST).unwrap();
                assert_eq!(
                    pair.a.udp_send(&handle, Some(endpoint(PEER)), b"stream"),
                    Ok(())
                );
                pair.a.flush().unwrap();
                let (mut requests, mut datagrams) = (0, 0);
                pair.drain_tx(Side::A, |frame| {
                    let eth = EthernetFrame::new_checked(frame).unwrap();
                    match eth.ethertype() {
                        EthernetProtocol::Arp => {
                            assert_eq!(frame, request(Side::B.ip()));
                            requests += 1;
                        }
                        EthernetProtocol::Ipv4 => {
                            assert_datagram(frame, PEER, Side::B.mac(), b"stream");
                            datagrams += 1;
                        }
                        protocol => panic!("unexpected protocol {protocol:?}"),
                    }
                });
                assert_eq!(datagrams, 1);
                assert_eq!(requests, usize::from(offset == 60_000));
                probes += requests;
            }
            assert_eq!(probes, 1);
            pair.inject(Side::A, &[reply(Side::B.ip(), Side::B.mac())]);
            assert_eq!(pair.a.receive(now(64_001), BURST).unwrap().rx_processed, 1);
            for offset in [64_001, 65_000] {
                pair.a.receive(now(offset), BURST).unwrap();
                assert_eq!(
                    pair.a.udp_send(&handle, Some(endpoint(PEER)), b"answered"),
                    Ok(())
                );
                assert_eq!(pair.a.flush().unwrap().tx_accepted, 1);
                assert_eq!(
                    pair.drain_tx(Side::A, |frame| {
                        assert_datagram(frame, PEER, Side::B.mac(), b"answered");
                    }),
                    1
                );
            }
            assert_eq!(pair.close(), 0);
        });
    }

}
