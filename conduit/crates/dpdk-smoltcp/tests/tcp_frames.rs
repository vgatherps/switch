#[allow(dead_code)]
#[path = "../benches/rx/mod.rs"]
mod rx_bench;

mod frames_core {
    // TCP frames on net_ring, with the test as the TCP peer: who frees a sent
    // frame and when, the mbuf and wire bytes of each zero-copy and copy case,
    // one frame broadcast over TCP sockets, a socket outliving its Stack, sockets
    // sharing an exhausted frame pool, and that no other TX packet is taken
    // for a frame send. Every test ends with every pool idle and each object
    // returned once.

    use std::ffi::CString;
    

    use dpdk_smoltcp::smoltcp::phy::{ChecksumCapabilities, ImmutableFrame};
    use dpdk_smoltcp::smoltcp::socket::tcp::{self, SendFrameError, State};
    use dpdk_smoltcp::smoltcp::time::Instant;
    use dpdk_smoltcp::smoltcp::wire::{
        ArpOperation, EthernetAddress, EthernetFrame, EthernetProtocol, EthernetRepr, IpAddress,
        IpEndpoint, IpProtocol, Ipv4Address, Ipv4Cidr, Ipv4Packet, Ipv4Repr, TcpControl, TcpPacket,
        TcpRepr, TcpSeqNumber,
    };
    use dpdk_smoltcp::{
        frame_reserve, rx_reserve, Stack, StackConfig, TcpHandle, Turn,
        DEFAULT_NEIGHBOR_CAPACITY,
    };
    use switch_dpdk_sys::{
        dpdk_raw_pktmbuf_free, dpdk_raw_ring_dequeue_burst, rte_mbuf, rte_mempool, RTE_PKTMBUF_HEADROOM,
    };
    use switch_test_kit::ring_port::{arp, RingPort};
    use switch_test_kit::{pair, wire, with_eal};

    const OURS: EthernetAddress = EthernetAddress([0x02, 0, 0, 0, 0, 0x01]);
    const OUR_IP: Ipv4Address = Ipv4Address::new(10, 0, 0, 1);
    const PEER: EthernetAddress = EthernetAddress([0x02, 0, 0, 0, 0, 0x02]);
    const PEER_IP: Ipv4Address = Ipv4Address::new(10, 0, 0, 2);
    const OTHER: EthernetAddress = EthernetAddress([0x02, 0, 0, 0, 0, 0x03]);
    const OTHER_IP: Ipv4Address = Ipv4Address::new(10, 0, 0, 3);
    const REMOTE_PORT: u16 = 80;
    const LOCAL_PORT: u16 = 49152;
    const PEER_ISN: TcpSeqNumber = TcpSeqNumber(1000);
    const T0: Instant = Instant::from_millis_const(5_000);
    const RING: u32 = 16;
    const PENDING: usize = 8;
    /// Ethernet, IPv4 and TCP headers of a data segment (no TCP options).
    const HEADERS: usize = 54;
    /// A frame's payload offset in its mbuf buffer: headroom + 42.
    const FRAME_DATA_OFF: u16 = RTE_PKTMBUF_HEADROOM as u16 + 42;
    /// A published TCP frame starts its 54 header bytes this far into its buffer.
    const PUBLISHED_DATA_OFF: u16 = FRAME_DATA_OFF - HEADERS as u16;
    /// Full-sized-segment estimate for one 4 KiB socket, including the six-frame floor.
    const SMALL_FRAMES: usize = 6;

    fn small_socket() -> tcp::Config {
        pair::tcp_socket_sized(4096)
    }

    /// One Stack on a net_ring fixture, driven at `now`; the test is its peer.
    struct Host {
        fixture: RingPort,
        stack: Stack,
        now: Instant,
        frame_pool: *mut rte_mempool,
        tx_pool: *mut rte_mempool,
    }

    /// One established connection to the peer, which sends no data.
    struct Conn {
        handle: TcpHandle,
        port: u16,
        /// The sequence number of our next new byte.
        seq: TcpSeqNumber,
        /// The peer's next sequence number.
        peer_seq: TcpSeqNumber,
    }

    /// One packet taken off the TX ring, owned until dropped.
    struct Sent(*mut rte_mbuf);

    impl Drop for Sent {
        fn drop(&mut self) {
            // SAFETY: this value owns the ring's reference to the mbuf.
            unsafe { dpdk_raw_pktmbuf_free(self.0) };
        }
    }

    impl Sent {
        fn mbuf(&self) -> &rte_mbuf {
            // SAFETY: the ring's reference keeps the mbuf alive while self lives.
            unsafe { &*self.0 }
        }

        fn bytes(&self) -> &[u8] {
            let m = self.mbuf();
            assert_eq!(m.nb_segs(), 1);
            // SAFETY: a single-segment mbuf's data_len bytes from data_ptr.
            unsafe { std::slice::from_raw_parts(m.data_ptr(), usize::from(m.data_len())) }
        }

        fn tcp(&self) -> TcpRepr<'_> {
            segment(self.bytes())
        }

        /// A frame-pool frame published in place: headers right before the
        /// payload, lengths set, no offload, `refcnt` references.
        fn assert_published(&self, frame_pool: *mut rte_mempool, payload: &[u8], refcnt: u16) {
            let m = self.mbuf();
            assert_eq!(m.pool, frame_pool, "not a frame-pool mbuf");
            assert_eq!(m.nb_segs(), 1);
            assert_eq!(m.data_off(), PUBLISHED_DATA_OFF);
            assert_eq!(usize::from(m.data_len()), HEADERS + payload.len());
            assert_eq!(m.pkt_len(), u32::from(m.data_len()));
            assert_eq!(metadata(m), (0, 0, 0, 0));
            assert_eq!(m.refcnt(), refcnt);
            assert_eq!(self.tcp().payload, payload);
        }

        /// A reserve (TX) pool copy carrying `payload`.
        fn assert_copied(&self, tx_pool: *mut rte_mempool, payload: &[u8]) {
            let m = self.mbuf();
            assert_eq!(m.pool, tx_pool, "not a TX-pool copy");
            assert_eq!(m.nb_segs(), 1);
            assert_eq!(m.refcnt(), 1);
            assert_eq!(self.tcp().payload, payload);
        }
    }

    /// (ol_flags, l2, l3, l4) of an mbuf.
    fn metadata(m: &rte_mbuf) -> (u64, u64, u64, u64) {
        // SAFETY: reading the tx_offload bitfield union of a live mbuf.
        let lengths = unsafe { &m.__bindgen_anon_3.__bindgen_anon_1 };
        (m.ol_flags(), lengths.l2_len(), lengths.l3_len(), lengths.l4_len())
    }

    /// The mbuf behind a frame-pool frame: its buffer starts FRAME_DATA_OFF bytes
    /// before the payload, after the mbuf header and the pool's 8-byte private
    /// area (switch pools keep a per-object cache slot there).
    fn frame_mbuf(frame: &ImmutableFrame, frame_pool: *mut rte_mempool) -> *const rte_mbuf {
        const PRIV_SIZE: usize = 8;
        let buf = frame.as_ref().as_ptr().wrapping_sub(usize::from(FRAME_DATA_OFF));
        let mbuf = buf
            .wrapping_sub(std::mem::size_of::<rte_mbuf>() + PRIV_SIZE)
            .cast::<rte_mbuf>();
        // SAFETY: a frame-pool frame's mbuf header precedes its private area and
        // buffer in the same pool object; checked against the buffer address,
        // private size and pool.
        unsafe {
            assert_eq!((*mbuf).buf_addr.cast::<u8>().cast_const(), buf);
            assert_eq!(usize::from((*mbuf).priv_size), PRIV_SIZE);
            assert_eq!((*mbuf).pool, frame_pool);
        }
        mbuf
    }

    /// (refcnt, data_off, data_len, ol_flags) of the frame's mbuf.
    fn frame_state(frame: &ImmutableFrame, frame_pool: *mut rte_mempool) -> (u16, u16, u16, u64) {
        // SAFETY: the frame's reference keeps its mbuf alive.
        let m = unsafe { &*frame_mbuf(frame, frame_pool) };
        (m.refcnt(), m.data_off(), m.data_len(), m.ol_flags())
    }

    fn segment(frame: &[u8]) -> TcpRepr<'_> {
        let eth = EthernetFrame::new_checked(frame).unwrap();
        assert_eq!(
            (eth.src_addr(), eth.dst_addr(), eth.ethertype()),
            (OURS, PEER, EthernetProtocol::Ipv4)
        );
        let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
        let ip_repr = Ipv4Repr::parse(&ip, &ChecksumCapabilities::default()).unwrap();
        assert_eq!(
            (ip_repr.src_addr, ip_repr.dst_addr, ip_repr.next_header),
            (OUR_IP, PEER_IP, IpProtocol::Tcp)
        );
        let tcp = TcpPacket::new_checked(ip.payload()).unwrap();
        TcpRepr::parse(
            &tcp,
            &IpAddress::Ipv4(OUR_IP),
            &IpAddress::Ipv4(PEER_IP),
            &ChecksumCapabilities::default(),
        )
        .unwrap()
    }

    fn from_peer(tcp: &TcpRepr<'_>) -> Vec<u8> {
        let caps = ChecksumCapabilities::default();
        let eth = EthernetRepr {
            src_addr: PEER,
            dst_addr: OURS,
            ethertype: EthernetProtocol::Ipv4,
        };
        let ip = Ipv4Repr {
            src_addr: PEER_IP,
            dst_addr: OUR_IP,
            next_header: IpProtocol::Tcp,
            payload_len: tcp.buffer_len(),
            hop_limit: 64,
        };
        let mut bytes = vec![0; eth.buffer_len() + ip.buffer_len() + tcp.buffer_len()];
        let mut frame = EthernetFrame::new_unchecked(&mut bytes);
        eth.emit(&mut frame);
        let mut packet = Ipv4Packet::new_unchecked(frame.payload_mut());
        ip.emit(&mut packet, &caps);
        tcp.emit(
            &mut TcpPacket::new_unchecked(packet.payload_mut()),
            &IpAddress::Ipv4(PEER_IP),
            &IpAddress::Ipv4(OUR_IP),
            &caps,
        );
        bytes
    }

    fn peer_segment(conn: &Conn, control: TcpControl, ack: TcpSeqNumber, window: u16) -> TcpRepr<'static> {
        TcpRepr {
            src_port: REMOTE_PORT,
            dst_port: conn.port,
            control,
            seq_number: conn.peer_seq,
            ack_number: Some(ack),
            window_len: window,
            window_scale: None,
            max_seg_size: None,
            sack_permitted: false,
            sack_ranges: [None; 3],
            timestamp: None,
            payload: &[],
        }
    }

    /// The peer's pure ACK of our bytes up to `ack`, advertising `window`.
    fn ack(conn: &Conn, ack: TcpSeqNumber, window: u16) -> Vec<u8> {
        from_peer(&peer_segment(conn, TcpControl::None, ack, window))
    }

    fn pool_named(name: &str, suffix: &str) -> *mut rte_mempool {
        wire::pool_by_name(&CString::new(format!("{name}_{suffix}")).unwrap())
    }

    impl Host {
        /// IP MTU 1500, TX ring and descriptors 16, tx_pending 8, kit TX pool,
        /// an RX pool of its reserve plus six mbufs per socket; the frame pool holds
        /// `frame_pool` frames when given, else the kit's 63.
        fn new(eal: &dpdk_smoltcp::Eal, name: &str, max_sockets: usize, frame_pool: Option<u32>) -> Self {
            let fixture = RingPort::new(name, RING, RING);
            let mut config = fixture.config();
            let reserve = rx_reserve(config.rx_descriptors, config.rx_burst, 8, config.rx_pool.cache_size);
            config.rx_pool.count = u32::try_from(reserve + 6 * max_sockets).unwrap();
            if let Some(count) = frame_pool {
                config.frame_pool.count = count;
            }
            let port = fixture.open_with(eal, config);
            let config = StackConfig {
                max_udp_sockets: 0,
                ethernet: OURS,
                ipv4: Ipv4Cidr::new(OUR_IP, 24),
                gateway: None,
                paths: &[],
                owned_ipv4: &[],
                random_seed: 1,
                neighbor_capacity: DEFAULT_NEIGHBOR_CAPACITY,
                max_sockets,
                rx_staging: 8,
                tx_pending: PENDING,
            };
            let stack = match Stack::new(port, config, T0) {
                Ok(stack) => stack,
                Err((_, error)) => panic!("{error}"),
            };
            Self {
                frame_pool: pool_named(name, "frp"),
                tx_pool: pool_named(name, "txp"),
                fixture,
                stack,
                now: T0,
            }
        }

        fn turn(&mut self) -> Turn {
            self.stack.turn(self.now, 32).unwrap()
        }

        fn frame_in_use(&self) -> u32 {
            self.fixture.frame_in_use()
        }

        fn tx_in_use(&self) -> u32 {
            self.fixture.in_use().1
        }

        /// Every packet on the TX ring, in order, owned by the result.
        fn take(&self) -> Vec<Sent> {
            let mut sent = Vec::new();
            loop {
                let mut raw = [std::ptr::null_mut::<rte_mbuf>(); 16];
                // SAFETY: dequeues up to 16 mbuf pointers into `raw`.
                let count = unsafe {
                    dpdk_raw_ring_dequeue_burst(
                        self.fixture.tx_ring(),
                        raw.as_mut_ptr().cast(),
                        16,
                        std::ptr::null_mut(),
                    )
                } as usize;
                if count == 0 {
                    return sent;
                }
                sent.extend(raw[..count].iter().map(|&m| Sent(m)));
            }
        }

        fn frame(&mut self, payload: &[u8]) -> ImmutableFrame {
            let mut frame = self.stack.tx_frame().expect("frame pool has a frame");
            frame.as_mut()[..payload.len()].copy_from_slice(payload);
            frame.truncate(payload.len());
            frame.freeze()
        }

        fn send_frame(&mut self, conn: &Conn, payload: &[u8]) {
            let frame = self.frame(payload);
            if let Err((_, error)) = self.stack.tcp_send_frame(&conn.handle, frame) {
                panic!("send_frame: {error}");
            }
        }

        /// Connect from `port` with `config`; the peer answers ARP and the
        /// handshake with MSS 1460 and a 65535-byte window without scaling.
        fn connect(&mut self, port: u16, config: tcp::Config) -> Conn {
            let handle = self.stack.add_tcp(config).unwrap();
            self.stack.tcp_mut(&handle).set_ack_delay(None);
            self.stack
                .connect(&handle, IpEndpoint::new(PEER_IP.into(), REMOTE_PORT), port)
                .unwrap();
            self.turn();
            let mut sent = self.take();
            if EthernetFrame::new_checked(sent[0].bytes()).unwrap().ethertype() == EthernetProtocol::Arp {
                drop(sent);
                self.fixture.inject(&[arp(ArpOperation::Reply, OURS, (PEER, PEER_IP), (OURS, OUR_IP))]);
                self.turn();
                sent = self.take();
            }
            assert_eq!(sent.len(), 1);
            let syn = sent[0].tcp();
            assert_eq!(syn.control, TcpControl::Syn);
            let seq = syn.seq_number + 1;
            drop(sent);
            let conn = Conn { handle, port, seq, peer_seq: PEER_ISN };
            let mut syn_ack = peer_segment(&conn, TcpControl::Syn, seq, 65535);
            syn_ack.max_seg_size = Some(1460);
            self.fixture.inject(&[from_peer(&syn_ack)]);
            self.turn();
            let sent = self.take();
            assert_eq!(sent.len(), 1);
            assert_eq!(sent[0].tcp().ack_number, Some(PEER_ISN + 1));
            assert_eq!(self.stack.tcp(&conn.handle).state(), State::Established);
            Conn { peer_seq: PEER_ISN + 1, ..conn }
        }

        /// Deliver the peer's ACK of `conn` up to `to` with a 65535-byte window.
        fn ack(&mut self, conn: &Conn, to: TcpSeqNumber) {
            self.fixture.inject(&[ack(conn, to, 65535)]);
            let turn = self.stack.receive(self.now, 32).unwrap();
            assert_eq!(turn.rx_processed, 1);
        }

        /// Run until the socket's retransmission timer fires and something is sent.
        fn until_retransmit(&mut self, conn: &Conn) {
            let retransmits = self.stack.tcp(&conn.handle).retransmits();
            self.now = self.stack.poll_at().expect("retransmission deadline");
            while self.turn().tx_accepted == 0 {
                self.now = self.stack.poll_at().expect("retransmission deadline");
            }
            assert_eq!(self.stack.tcp(&conn.handle).retransmits(), retransmits + 1);
        }

        /// Every pool idle and each object returned once, then close.
        fn finish(self) {
            drop(self.take());
            let port = self.stack.into_port();
            assert_eq!(self.fixture.in_use(), (0, 0));
            assert_eq!(self.fixture.frame_in_use(), 0);
            self.fixture.assert_returned_exactly_once();
            port.try_close().unwrap();
            self.fixture.close();
        }
    }

    #[switch_test_support::pinned_test]
    fn tx_completion_before_ack_frees_on_ack() {
        with_eal(|eal| {
            let mut host = Host::new(eal, "tcbefore", 1, None);
            let conn = host.connect(LOCAL_PORT, small_socket());
            host.send_frame(&conn, b"completion first");
            host.turn();
            let sent = host.take();
            assert_eq!(sent.len(), 1);
            sent[0].assert_published(host.frame_pool, b"completion first", 2);
            drop(sent);
            assert_eq!(host.frame_in_use(), 1);
            host.ack(&conn, conn.seq + 16);
            assert_eq!(host.frame_in_use(), 0);
            assert_eq!(host.stack.tcp(&conn.handle).send_queue(), 0);
            host.finish();
        });
    }

    #[switch_test_support::pinned_test]
    fn ack_before_tx_completion_frees_on_drain() {
        with_eal(|eal| {
            let mut host = Host::new(eal, "tcafter", 1, None);
            let conn = host.connect(LOCAL_PORT, small_socket());
            host.send_frame(&conn, b"ack first");
            host.turn();
            host.ack(&conn, conn.seq + 9);
            assert_eq!(host.stack.tcp(&conn.handle).send_queue(), 0);
            assert_eq!(host.frame_in_use(), 1);
            let sent = host.take();
            assert_eq!(sent.len(), 1);
            sent[0].assert_published(host.frame_pool, b"ack first", 1);
            drop(sent);
            assert_eq!(host.frame_in_use(), 0);
            host.finish();
        });
    }

    #[switch_test_support::pinned_test]
    fn send_unique_in_place() {
        with_eal(|eal| {
            let mut host = Host::new(eal, "inplace", 1, None);
            let conn = host.connect(LOCAL_PORT, small_socket());
            let payload = pair::pattern(1460, 3);
            let tx_before = host.tx_in_use();
            host.send_frame(&conn, &payload);
            assert_eq!(host.turn().tx_accepted, 1);
            assert_eq!(host.tx_in_use(), tx_before);
            let sent = host.take();
            assert_eq!(sent.len(), 1);
            sent[0].assert_published(host.frame_pool, &payload, 2);
            let tcp = sent[0].tcp();
            assert_eq!((tcp.seq_number, tcp.ack_number, tcp.control), (conn.seq, Some(conn.peer_seq), TcpControl::Psh));
            drop(sent);
            host.ack(&conn, conn.seq + payload.len());
            host.finish();
        });
    }

    #[switch_test_support::pinned_test]
    fn retransmit_single_frame_in_place() {
        with_eal(|eal| {
            let mut host = Host::new(eal, "rtxplace", 1, None);
            let conn = host.connect(LOCAL_PORT, small_socket());
            let payload = pair::pattern(700, 5);
            host.send_frame(&conn, &payload);
            host.turn();
            let first = host.take();
            first[0].assert_published(host.frame_pool, &payload, 2);
            drop(first);
            let tx_before = host.tx_in_use();
            host.until_retransmit(&conn);
            assert_eq!(host.tx_in_use(), tx_before);
            let again = host.take();
            assert_eq!(again.len(), 1);
            again[0].assert_published(host.frame_pool, &payload, 2);
            assert_eq!(again[0].tcp().seq_number, conn.seq);
            drop(again);
            host.ack(&conn, conn.seq + payload.len());
            host.finish();
        });
    }

    #[switch_test_support::pinned_test]
    fn retransmit_copies_coalesced() {
        with_eal(|eal| {
            let mut host = Host::new(eal, "rtxcopy", 1, None);
            let conn = host.connect(LOCAL_PORT, small_socket());
            let (one, two) = (pair::pattern(64, 1), pair::pattern(64, 2));
            host.send_frame(&conn, &one);
            host.turn();
            host.send_frame(&conn, &two);
            host.turn();
            let first = host.take();
            assert_eq!(first.len(), 2);
            let tx_before = host.tx_in_use();
            host.until_retransmit(&conn);
            assert_eq!(host.tx_in_use(), tx_before + 1);
            let copy = host.take();
            assert_eq!(copy.len(), 1);
            let both = [one.as_slice(), two.as_slice()].concat();
            copy[0].assert_copied(host.tx_pool, &both);
            assert_eq!(copy[0].tcp().seq_number, conn.seq);
            first[0].assert_published(host.frame_pool, &one, 2);
            first[1].assert_published(host.frame_pool, &two, 2);
            drop((first, copy));
            host.ack(&conn, conn.seq + 128);
            host.finish();
        });
    }

    #[switch_test_support::pinned_test]
    fn shared_frame_send_copies() {
        with_eal(|eal| {
            let mut host = Host::new(eal, "sharecp", 1, None);
            let conn = host.connect(LOCAL_PORT, small_socket());
            let frame = host.frame(b"shared payload");
            let before = frame_state(&frame, host.frame_pool);
            assert_eq!(before, (1, FRAME_DATA_OFF, 0, 0));
            if let Err((_, error)) = host.stack.tcp_send_frame(&conn.handle, frame.clone()) {
                panic!("{error}");
            }
            assert_eq!(host.turn().tx_accepted, 1);
            let sent = host.take();
            assert_eq!(sent.len(), 1);
            sent[0].assert_copied(host.tx_pool, b"shared payload");
            assert_eq!(frame_state(&frame, host.frame_pool), (2, FRAME_DATA_OFF, 0, 0));
            drop(sent);
            host.ack(&conn, conn.seq + 14);
            assert_eq!(frame_state(&frame, host.frame_pool), (1, FRAME_DATA_OFF, 0, 0));
            assert_eq!(frame.as_ref(), b"shared payload");
            drop(frame);
            host.finish();
        });
    }

    #[switch_test_support::pinned_test]
    fn broadcast_frame_over_tcp() {
        with_eal(|eal| {
            const N: usize = 8;
            let pool = frame_reserve(RING as u16, PENDING) + N * SMALL_FRAMES + 1;
            let mut host = Host::new(eal, "bcasttcp", N, Some(pool as u32));
            let conns: Vec<_> = (0..N).map(|i| host.connect(LOCAL_PORT + i as u16, small_socket())).collect();
            let payload = pair::pattern(300, 4);
            let frame = host.frame(&payload);
            let tx_before = host.tx_in_use();
            for conn in &conns {
                if let Err((_, error)) = host.stack.tcp_send_frame(&conn.handle, frame.clone()) {
                    panic!("{error}");
                }
            }
            assert_eq!(frame_state(&frame, host.frame_pool), (N as u16 + 1, FRAME_DATA_OFF, 0, 0));
            assert_eq!(host.turn().tx_accepted, N);
            assert_eq!(host.tx_in_use(), tx_before + N as u32);
            let sent = host.take();
            assert_eq!(sent.len(), N);
            for (sent, conn) in sent.iter().zip(&conns) {
                sent.assert_copied(host.tx_pool, &payload);
                let tcp = sent.tcp();
                assert_eq!((tcp.dst_port, tcp.src_port, tcp.seq_number), (REMOTE_PORT, conn.port, conn.seq));
            }
            drop(sent);
            assert_eq!(host.tx_in_use(), tx_before);
            assert_eq!(frame_state(&frame, host.frame_pool), (N as u16 + 1, FRAME_DATA_OFF, 0, 0));
            for (released, conn) in conns.iter().enumerate() {
                host.ack(conn, conn.seq + payload.len());
                let refs = (N - released) as u16;
                assert_eq!(frame_state(&frame, host.frame_pool), (refs, FRAME_DATA_OFF, 0, 0));
            }
            assert_eq!(host.frame_in_use(), 1);
            drop(frame);
            host.finish();
        });
    }

    #[switch_test_support::pinned_test]
    fn tcp_frame_from_other_stack_is_foreign() {
        with_eal(|eal| {
            let mut a = Host::new(eal, "forna", 1, None);
            let mut b = Host::new(eal, "fornb", 1, None);
            let conn = b.connect(LOCAL_PORT, small_socket());
            let frame = a.frame(b"from A");
            let (frame, error) = b.stack.tcp_send_frame(&conn.handle, frame).unwrap_err();
            assert_eq!(error, SendFrameError::Foreign);
            assert_eq!(frame.as_ref(), b"from A");
            assert_eq!((a.frame_in_use(), b.frame_in_use()), (1, 0));
            assert_eq!(b.stack.tcp(&conn.handle).send_queue(), 0);
            drop(frame);
            a.finish();
            b.finish();
        });
    }

    #[switch_test_support::pinned_test]
    fn frame_pool_exhaustion_refuses_sends_until_acked_frames_return() {
        with_eal(|eal| {
            let pool = frame_reserve(RING as u16, PENDING) + SMALL_FRAMES;
            let mut host = Host::new(eal, "framshr", 3, Some(pool as u32));
            let first = host.connect(LOCAL_PORT, small_socket());
            let second = host.connect(LOCAL_PORT + 1, small_socket());
            let third = host.stack.add_tcp(small_socket()).unwrap();
            let mut held = Vec::new();
            while let Some(frame) = host.stack.tx_frame() {
                held.push(frame);
            }
            assert_eq!(held.len(), pool);
            held.truncate(pool - 3);

            let fill = pair::pattern(4096, 9);
            assert_eq!(host.stack.tcp_mut(&first.handle).send_slice(&fill), Ok(4096));
            assert_eq!(host.stack.tcp_mut(&second.handle).send_slice(b"waits"), Ok(0));
            assert_eq!(host.stack.tcp(&second.handle).send_queue(), 0);
            assert!(host.stack.tx_frame().is_none());
            host.turn();
            let sent = host.take();
            let bytes: Vec<u8> = sent.iter().flat_map(|sent| sent.tcp().payload.to_vec()).collect();
            assert_eq!(bytes, fill);
            drop(sent);
            // The TX ring released its references; the unacknowledged data still holds the frames.
            assert_eq!(host.stack.tcp_mut(&second.handle).send_slice(b"waits"), Ok(0));

            host.ack(&first, first.seq + 4096);
            assert_eq!(host.stack.tcp_mut(&second.handle).send_slice(b"waits"), Ok(5));
            host.turn();
            let sent = host.take();
            assert_eq!(sent.len(), 1);
            assert_eq!(sent[0].tcp().payload, b"waits");
            drop(sent);
            host.ack(&second, second.seq + 5);
            drop(held);
            drop(third);
            host.finish();
        });
    }

    #[switch_test_support::pinned_test]
    fn app_held_saturation_leaves_ack_and_arp_working() {
        with_eal(|eal| {
            let mut host = Host::new(eal, "appfull", 1, None);
            let conn = host.connect(LOCAL_PORT, small_socket());
            let free = 63 - frame_reserve(RING as u16, PENDING) - SMALL_FRAMES;
            let held: Vec<_> = (0..free).map(|_| host.stack.tx_frame().unwrap()).collect();

            let mut data = peer_segment(&conn, TcpControl::Psh, conn.seq, 65535);
            data.payload = b"peer data";
            host.fixture.inject(&[from_peer(&data)]);
            host.fixture.inject(&[arp(
                ArpOperation::Request,
                EthernetAddress::BROADCAST,
                (OTHER, OTHER_IP),
                (EthernetAddress::BROADCAST, OUR_IP),
            )]);
            host.turn();
            let replies = host.take();
            assert_eq!(replies.len(), 2);
            let (arp_replies, acks): (Vec<_>, Vec<_>) = replies.iter().partition(|sent| {
                EthernetFrame::new_checked(sent.bytes()).unwrap().ethertype() == EthernetProtocol::Arp
            });
            assert_eq!(acks[0].tcp().ack_number, Some(conn.peer_seq + 9));
            let eth = EthernetFrame::new_checked(arp_replies[0].bytes()).unwrap();
            assert_eq!(eth.dst_addr(), OTHER);
            drop(replies);

            let fill = pair::pattern(4096, 6);
            assert_eq!(host.stack.tcp_mut(&conn.handle).send_slice(&fill), Ok(4096));
            assert_eq!(host.stack.tcp(&conn.handle).send_queue(), 4096);
            host.turn();
            let sent = host.take();
            let bytes: Vec<u8> = sent.iter().flat_map(|sent| sent.tcp().payload.to_vec()).collect();
            assert_eq!(bytes, fill);
            drop(sent);
            host.ack(&conn, conn.seq + 4096);
            drop(held);
            host.finish();
        });
    }

}

mod frames_pair {
    // TCP frames between two Stacks over copying links: a 1 MiB stream sent as
    // frames arrives byte-exact, and lost segments are recovered by the copy
    // and in-place retransmit paths. `Pair::close` checks every pool is idle and
    // each object returned once.

    use dpdk_smoltcp::smoltcp::wire::TcpSeqNumber;
    use dpdk_smoltcp::{frame_reserve, rx_reserve, Stack, TcpHandle};
    
    use switch_test_kit::pair::{
        self, drain_bytes, establish, establish_sized, new_pair, pattern, segment, App, Dir, Pair,
        Side, T0,
    };
    use switch_test_kit::wire::Verdict;
    use switch_test_kit::with_eal;

    /// Queue `data[*sent..]` on `handle` in frames of at most one MSS while the
    /// socket has byte room and the shared pool has frames; returns whether anything was queued.
    fn send_frames(stack: &mut Stack, handle: &TcpHandle, data: &[u8], sent: &mut usize) -> bool {
        let start = *sent;
        while *sent < data.len() {
            let socket = stack.tcp(handle);
            let mss = socket.max_segment_payload().expect("established");
            let room = socket.frame_send_room();
            if room == 0 {
                break;
            }
            let Some(mut frame) = stack.tx_frame() else {
                break;
            };
            let len = (data.len() - *sent).min(mss).min(room);
            frame.as_mut()[..len].copy_from_slice(&data[*sent..*sent + len]);
            frame.truncate(len);
            let frame = frame.freeze();
            if let Err((_, error)) = stack.tcp_send_frame(handle, frame) {
                panic!("frame within frame_send_room refused: {error}");
            }
            *sent += len;
        }
        *sent != start
    }

    /// A's sequence number and payload length of each data segment in `frames`.
    fn a_data(frames: &[(Dir, Vec<u8>)]) -> Vec<(TcpSeqNumber, Vec<u8>)> {
        frames
            .iter()
            .filter(|(dir, frame)| *dir == Dir::AToB && frame[12..14] == [0x08, 0x00])
            .map(|(_, frame)| segment(frame, Side::A))
            .filter(|tcp| !tcp.payload.is_empty())
            .map(|tcp| (tcp.seq_number, tcp.payload.to_vec()))
            .collect()
    }

    /// A's next sequence number, read off its final handshake ACK.
    fn next_seq(handshake: &[(Dir, Vec<u8>)]) -> TcpSeqNumber {
        let (dir, frame) = handshake.last().expect("handshake frames");
        assert_eq!(*dir, Dir::AToB);
        segment(frame, Side::A).seq_number
    }

    /// Drive until B has read `expected` on `server`, with nothing more to send.
    fn deliver(pair: &mut Pair, server: &TcpHandle, expected: &[u8]) -> Vec<(Dir, Vec<u8>)> {
        let mut frames = Vec::new();
        let mut received = Vec::new();
        pair.drive(
            |dir, frame| frames.push((dir, frame.to_vec())),
            |_, b| {
                let bytes = drain_bytes(b.tcp_mut(server)).unwrap();
                let moved = !bytes.is_empty();
                received.extend_from_slice(&bytes);
                if received.len() == expected.len() {
                    App::Done
                } else if moved {
                    App::Moved
                } else {
                    App::Idle
                }
            },
        );
        assert!(received == expected, "B read different bytes");
        // B's last ACK can still be on its TX ring when the read completes.
        pair.drive_rounds(
            |dir, frame| frames.push((dir, frame.to_vec())),
            |last, _, _| if last.moved() { App::Moved } else { App::Done },
        );
        frames
    }

    #[switch_test_support::pinned_test]
    fn tcp_frames_1mib_byte_exact() {
        with_eal(|eal| {
            const BUFFER: usize = 65536;
            let configs = [pair::config(Side::A), pair::config(Side::B)];
            let mut pair = Pair::with_ports(eal, ["mibfa", "mibfb"], configs, T0, 128, |side, port| {
                let stack = configs[side.index()];
                let full = pair::windows(port.mtu, [BUFFER]);
                port.rx_pool.count = pair::pool_count(
                    rx_reserve(port.rx_descriptors, port.rx_burst, stack.rx_staging, port.rx_pool.cache_size),
                    full,
                );
                port.frame_pool.count =
                    pair::pool_count(frame_reserve(port.tx_descriptors, stack.tx_pending), full);
            });
            let ([client, server], _) = establish_sized(&mut pair, Side::A, BUFFER);
            let data = pattern(1 << 20, 11);
            let (mut sent, mut received) = (0, Vec::with_capacity(data.len()));
            pair.drive(
                |_, _| {},
                |a, b| {
                    let queued = send_frames(a, &client, &data, &mut sent);
                    let bytes = drain_bytes(b.tcp_mut(&server)).unwrap();
                    let moved = queued || !bytes.is_empty();
                    received.extend_from_slice(&bytes);
                    if received.len() == data.len() && a.tcp(&client).send_queue() == 0 {
                        App::Done
                    } else if moved {
                        App::Moved
                    } else {
                        App::Idle
                    }
                },
            );
            assert!(received == data, "B read different bytes");
            // The final ACK can still be in flight when the application reads the
            // last bytes; process it and drain the links before checking teardown.
            pair.drive_rounds(
                |_, _| {},
                |last, _, _| if last.moved() { App::Moved } else { App::Done },
            );
            for link in [&pair.a_to_b, &pair.b_to_a] {
                assert_eq!((link.ring_full, link.pool_empty, link.dropped, link.held), (0, 0, 0, 0));
            }
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn dupack_fast_retransmit() {
        with_eal(|eal| {
            let mut pair = new_pair(eal, ["dupfa", "dupfb"]);
            let ([client, server], handshake) = establish(&mut pair, Side::A);
            let a_seq = next_seq(&handshake);
            let mut dropped = false;
            pair.a_to_b.impair(move |frame| {
                if !dropped && frame[12..14] == [0x08, 0x00] && !segment(frame, Side::A).payload.is_empty() {
                    dropped = true;
                    Verdict::Drop
                } else {
                    Verdict::Deliver
                }
            });
            let data = pattern(4000, 12);
            for chunk in data.chunks(1000) {
                let mut sent = 0;
                assert!(send_frames(&mut pair.a, &client, chunk, &mut sent));
            }
            let start = pair.now();
            let frames = deliver(&mut pair, &server, &data);
            let segments = a_data(&frames);
            assert_eq!(segments.len(), 4, "three after the loss and one retransmission");
            assert_eq!(segments[3], (a_seq, data[..1460].to_vec()));
            assert_eq!(pair.now(), start, "recovered without waiting for a timer");
            assert_eq!(pair.close(), 0);
        });
    }
}

mod stack_frames {
    // The Stack's TX frame pool on net_ring: `Stack::tx_frame`, `Stack::new`'s
    // frame-pool and RX-pool floors, kit descriptor sizing, and frames outliving
    // the Stack and the Port.

    

    use dpdk_smoltcp::smoltcp::time::Instant;
    use dpdk_smoltcp::smoltcp::wire::{EthernetAddress, Ipv4Address, Ipv4Cidr};
    use dpdk_smoltcp::{
        tx_reserve, Port, PortError, Stack, StackConfig, StackError,
        DEFAULT_NEIGHBOR_CAPACITY,
    };
    use switch_test_kit::ring_port::RingPort;
    use switch_test_kit::with_eal;

    const T: Instant = Instant::from_millis_const(10);

    fn config(tx_pending: usize) -> StackConfig<'static> {
        StackConfig {
            max_udp_sockets: 0,
            ethernet: EthernetAddress([0x02, 0, 0, 0, 0, 0x01]),
            ipv4: Ipv4Cidr::new(Ipv4Address::new(10, 0, 0, 1), 24),
            gateway: None,
            paths: &[],
            owned_ipv4: &[],
            random_seed: 1,
            neighbor_capacity: DEFAULT_NEIGHBOR_CAPACITY,
            max_sockets: 1,
            rx_staging: 8,
            tx_pending,
        }
    }

    fn stack(port: Port, tx_pending: usize) -> Stack {
        match Stack::new(port, config(tx_pending), T) {
            Ok(stack) => stack,
            Err((_, error)) => panic!("{error}"),
        }
    }

    /// Every pool back to zero and each object returned once, then close.
    fn finish(fixture: RingPort, port: Port) {
        assert_eq!(fixture.in_use(), (0, 0));
        assert_eq!(fixture.frame_in_use(), 0);
        fixture.assert_returned_exactly_once();
        port.try_close().unwrap();
        fixture.close();
    }

    #[switch_test_support::pinned_test]
    fn tx_frame_allocates_full_capacity_frames_until_the_pool_is_empty() {
        with_eal(|eal| {
            let fixture = RingPort::new("frame_alloc", 16, 16);
            let mut stack = stack(fixture.open(eal), 8);
            let mut frames = Vec::new();
            while let Some(frame) = stack.tx_frame() {
                // IP MTU 1500 − 28: the largest UDP payload.
                assert_eq!(frame.len(), 1472);
                frames.push(frame);
            }
            // The kit's frame pool holds 63.
            assert_eq!(frames.len(), 63);
            assert_eq!(fixture.frame_in_use(), 63);
            let origin = frames[0].ctx();
            assert!(frames.iter().all(|frame| frame.ctx() == origin));

            let mut frame = frames.pop().unwrap();
            let payload = b"frame payload";
            frame.as_mut()[..payload.len()].copy_from_slice(payload);
            frame.truncate(payload.len());
            let frame = frame.freeze();
            assert_eq!(frame.as_ref(), payload);
            drop(frame);
            assert_eq!(fixture.frame_in_use(), 62);
            let again = stack.tx_frame().expect("a dropped frame returns to the pool");
            assert_eq!(again.len(), 1472);
            assert!(stack.tx_frame().is_none());
            drop((again, frames));
            assert_eq!(fixture.frame_in_use(), 0);
            finish(fixture, stack.into_port());
        });
    }

    #[switch_test_support::pinned_test]
    fn frame_pool_admission_refuses() {
        with_eal(|eal| {
            assert_eq!(tx_reserve(16, 8), 24);
            for count in [24, 25] {
                let fixture = RingPort::new("frame_admit", 16, 16);
                let mut port_config = fixture.config();
                port_config.frame_pool.count = count;
                let port = fixture.open_with(eal, port_config);
                let identity = format!("{port:?}");
                match Stack::new(port, config(8), T) {
                    Err((port, error)) => {
                        assert_eq!(count, 24);
                        assert_eq!(
                            error,
                            StackError::TxFramePoolTooSmall { count: 24, required: 25 }
                        );
                        assert_eq!(format!("{port:?}"), identity);
                        finish(fixture, port);
                    }
                    Ok(stack) => {
                        assert_eq!(count, 25);
                        finish(fixture, stack.into_port());
                    }
                }
            }
        });
    }

    #[switch_test_support::pinned_test]
    fn frames_outlive_stack_via_into_port() {
        with_eal(|eal| {
            let fixture = RingPort::new("frame_life", 16, 16);
            let mut stack = stack(fixture.open(eal), 8);
            let mut frame = stack.tx_frame().unwrap();
            let port = stack.into_port();
            let (port, error) = port.try_close().unwrap_err();
            assert_eq!(error, PortError::OutstandingBuffers { rx: 0, tx: 0, frame: 1 });
            // The Port is closed; the frame is still the application's.
            frame.as_mut()[..4].copy_from_slice(b"live");
            frame.truncate(4);
            let frame = frame.freeze();
            assert_eq!(frame.as_ref(), b"live");
            drop(frame);
            assert_eq!(fixture.frame_in_use(), 0);
            port.try_close().unwrap();
            fixture.close();
        });
    }

}

mod rx_segments {
    use switch_test_kit::pair::{BUDGET, CLIENT_PORT, SERVER_PORT, Side, pattern, segment};
    use switch_test_kit::with_eal;
    use dpdk_smoltcp::Turn;
    use dpdk_smoltcp::smoltcp::wire::TcpControl;

    use super::rx_bench as rx;

    fn assert_turn(turn: Turn, received: usize, sent: usize) {
        assert_eq!(
            turn,
            Turn {
                rx_received: received,
                rx_rejected: 0,
                rx_processed: received,
                rx_staged: 0,
                tx_accepted: sent,
                tx_pending: 0,
            }
        );
    }

    #[switch_test_support::pinned_test]
    fn rx_segments_keep_incoming_frames_until_read() {
        with_eal(|eal| {
            let k = 8usize;
            let buffer = 3usize
                .checked_mul(k)
                .expect("buffer segments")
                .checked_mul(1448)
                .expect("socket buffer");
            for seg in [64usize, 65, 200, 512, 1448] {
                let batch = k.checked_mul(seg).expect("batch bytes");
                let payload = pattern(batch, 7);
                let (mut pair, handles) = rx::setup(eal, k, buffer);
                let [client, server] = handles;
                let now = pair.now();
                if seg == rx::MSS {
                    assert_eq!(pair.a.tcp_mut(&client).send_slice(&payload), Ok(batch));
                    assert_turn(pair.a.turn(now, BUDGET).unwrap(), 0, k);
                } else {
                    for bytes in payload.chunks_exact(seg) {
                        assert_eq!(pair.a.tcp_mut(&client).send_slice(bytes), Ok(seg));
                        assert_turn(pair.a.turn(now, BUDGET).unwrap(), 0, 1);
                    }
                }
                assert_eq!(pair.in_use()[1].0, 0, "B RX pool before forwarding");
                let mut offset = 0usize;
                let mut ack = None;
                let count = pair.a_to_b.forward_with(|frame| {
                    let len = if seg == rx::MSS { 1460.min(batch - offset) } else { seg };
                    let end = offset.checked_add(len).expect("data frame offset");
                    assert_eq!(frame.len(), 54usize.checked_add(len).expect("frame bytes"));
                    let tcp = segment(frame, Side::A);
                    assert_eq!((tcp.src_port, tcp.dst_port), (CLIENT_PORT, SERVER_PORT));
                    assert_eq!(tcp.payload, &payload[offset..end]);
                    assert_eq!(
                        tcp.control,
                        if seg < rx::MSS || end == batch {
                            TcpControl::Psh
                        } else {
                            TcpControl::None
                        }
                    );
                    assert!(tcp.ack_number.is_some(), "data frame has no ACK flag");
                    assert_eq!(tcp.timestamp, None);
                    if let Some(expected) = ack {
                        assert_eq!(tcp.seq_number, expected, "in-order data sequence");
                    }
                    ack = Some(tcp.seq_number + len);
                    offset = end;
                });
                assert_eq!(count, k, "A→B frame count");
                assert_eq!(offset, batch);
                assert_eq!(pair.in_use()[1].0, 8, "B RX pool after forwarding");
                assert_turn(pair.b.turn(now, BUDGET).unwrap(), k, 1);
                assert_eq!(pair.in_use()[1].0, 8, "B RX pool after turn, seg={seg}");
                assert_eq!(pair.b.tcp(&server).recv_queue(), batch);
                let mut sink = vec![0; batch];
                let mut read = 0usize;
                let mut views = 0u32;
                while let Some(frame) = pair.b.tcp_mut(&server).recv().unwrap() {
                    let bytes = frame.payload();
                    assert!(!bytes.is_empty(), "empty held frame");
                    let end = read.checked_add(bytes.len()).expect("read bytes");
                    assert_eq!(bytes, &payload[read..end]);
                    sink[read..end].copy_from_slice(bytes);
                    read = end;
                    views = views.checked_add(1).expect("held frames");
                }
                assert_eq!(read, batch);
                assert_eq!(views, 8);
                assert_eq!(sink, payload);
                assert_eq!(pair.in_use()[1].0, 0, "B RX pool after read");
                let expected = ack.expect("data frames");
                let count = pair.b_to_a.forward_with(|frame| {
                    assert_eq!(frame.len(), 54);
                    let tcp = segment(frame, Side::B);
                    assert_eq!((tcp.src_port, tcp.dst_port), (SERVER_PORT, CLIENT_PORT));
                    assert_eq!(tcp.control, TcpControl::None);
                    assert!(tcp.payload.is_empty(), "ACK frame has payload");
                    assert_eq!(tcp.timestamp, None);
                    assert_eq!(tcp.ack_number, Some(expected));
                });
                assert_eq!(count, 1, "B→A frame count");
                assert_turn(pair.a.turn(now, BUDGET).unwrap(), 1, 0);
                assert_eq!(pair.a_to_b.forward(), 0, "extra A→B frame after ACK");
                for (stack, handle) in [(&pair.a, client), (&pair.b, server)] {
                    let socket = stack.tcp(&handle);
                    assert_eq!((socket.send_queue(), socket.recv_queue()), (0, 0));
                }
                rx::close(pair);
            }
        });
    }
}

mod jumbo {
    // Two Stacks over net_ring at IP MTU 9000, a 9000/1500 pair, and the pool
    // room check `Port::open` applies at MTU 9000.

    use switch_test_kit::pair::drain_bytes;
    use dpdk_smoltcp::TcpHandle;
    use dpdk_smoltcp::smoltcp::socket::tcp::{self, State};
    use dpdk_smoltcp::smoltcp::iface::PathMtu;
    
    use dpdk_smoltcp::smoltcp::wire::{
        IpEndpoint, Ipv4Address, Ipv4Cidr, TcpControl, ETHERNET_HEADER_LEN, IPV4_HEADER_LEN,
        TCP_HEADER_LEN,
    };
    use dpdk_smoltcp::{frame_reserve, rx_reserve};
    use dpdk_smoltcp::Eal;
    

    use switch_test_kit::pair::{
        config, establish_sized, pattern, segment, tcp_socket_sized, App, Dir, Pair,
        Side, CLIENT_PORT, SERVER_PORT, T0,
    };
    use switch_test_kit::ring_port::resize;
    use switch_test_kit::with_eal;

    /// IP MTU and pool data room after headroom.
    type Size = (u16, u16);

    /// 9216 is 9000 + 26 (Ethernet header, FCS and two VLAN tags) rounded up to
    /// a multiple of 1 KiB, so a NIC that sizes RX buffers in 1 KiB steps still
    /// receives the whole frame in one buffer.
    const JUMBO: Size = (9000, 9216);
    /// More than 2 x MSS 8960, so a window holds two full jumbo segments.
    const BUFFER: usize = 32 * 1024;
    const TRANSFER: usize = 256 * 1024;
    /// Ring slots and pool packets per side: a window of standard-MTU segments plus
    /// its ACKs fits a ring, so the links drop nothing.
    const RING: u32 = 64;
    const POOL: u32 = 127;

    /// A Pair whose Ports have `sizes`, A then B.
    fn sized_pair(eal: &Eal, names: [&str; 2], sizes: [Size; 2]) -> Pair {
        sized_pair_with_mss_cap(eal, names, sizes, None)
    }

    fn sized_pair_with_mss_cap(
        eal: &Eal,
        names: [&str; 2],
        sizes: [Size; 2],
        cap: Option<u16>,
    ) -> Pair {
        sized_pair_with_paths(eal, names, sizes, cap, [&[], &[]])
    }

    fn sized_pair_with_paths(
        eal: &Eal,
        names: [&str; 2],
        sizes: [Size; 2],
        cap: Option<u16>,
        paths: [&[PathMtu]; 2],
    ) -> Pair {
        let mut configs = [config(Side::A), config(Side::B)];
        configs[0].paths = paths[0];
        configs[1].paths = paths[1];
        Pair::with_ports(eal, names, configs, T0, RING, |side, port| {
            let (mtu, room) = sizes[side.index()];
            resize(port, mtu, room);
            let mut socket = tcp_socket_sized(BUFFER);
            socket.mss_cap = cap;
            let reserve = rx_reserve(
                port.rx_descriptors,
                port.rx_burst,
                configs[side.index()].rx_staging,
                port.rx_pool.cache_size,
            );
            let count = reserve.checked_add(usize::try_from(RING).unwrap()).unwrap();
            port.rx_pool.count = u32::try_from(count).unwrap();
            let frames = frame_reserve(port.tx_descriptors, configs[side.index()].tx_pending)
                .checked_add(tcp::tx_mbuf_budget(&socket, usize::from(port.mtu)))
                .unwrap();
            port.frame_pool.count = u32::try_from(frames).unwrap();
            port.tx_pool.count = POOL;
        })
    }

    /// The MSS options of the SYN and SYN-ACK in `establish_sized`'s frames,
    /// which follow the ARP request and reply.
    fn handshake_mss(frames: &[(Dir, Vec<u8>)], client: Side) -> [Option<u16>; 2] {
        let server = client.other();
        assert_eq!((frames[2].0, frames[3].0), (client.dir(), server.dir()));
        let syn = segment(&frames[2].1, client);
        let syn_ack = segment(&frames[3].1, server);
        assert_eq!(
            (
                syn.control,
                syn.ack_number.is_some(),
                syn_ack.control,
                syn_ack.ack_number.is_some()
            ),
            (TcpControl::Syn, false, TcpControl::Syn, true)
        );
        [syn.max_seg_size, syn_ack.max_seg_size]
    }

    /// `from` sends `data` and the other side reads all of it. Returns the
    /// (payload, TCP header) lengths of every data segment `from` sent.
    fn transfer(
        pair: &mut Pair,
        handles: &[TcpHandle; 2],
        from: Side,
        data: &[u8],
    ) -> Vec<(usize, usize)> {
        let to = from.other();
        let mut sizes = Vec::new();
        let mut written = 0;
        let mut read = Vec::with_capacity(data.len());
        pair.drive(
            |dir, frame| {
                if dir != from.dir() {
                    return;
                }
                let tcp = segment(frame, from);
                if !tcp.payload.is_empty() {
                    assert_eq!(
                        frame.len(),
                        ETHERNET_HEADER_LEN + IPV4_HEADER_LEN + tcp.header_len() + tcp.payload.len()
                    );
                    sizes.push((tcp.payload.len(), tcp.header_len()));
                }
            },
            |a, b| {
                let (sender, receiver) = from.pick(a, b);
                let sent = sender
                    .tcp_mut(&handles[from.index()])
                    .send_slice(&data[written..])
                    .unwrap();
                written += sent;
                let buffer = drain_bytes(receiver.tcp_mut(&handles[to.index()])).unwrap();
                let got = buffer.len();
                read.extend_from_slice(&buffer[..got]);
                if read.len() == data.len() {
                    App::Done
                } else if sent + got > 0 {
                    App::Moved
                } else {
                    App::Idle
                }
            },
        );
        assert!(read == data, "received bytes differ");
        sizes
    }

    /// No segment exceeds the negotiated MSS; at least one fills it without TCP options.
    fn assert_segments(sizes: &[(usize, usize)], mss: usize) {
        assert!(!sizes.is_empty(), "no data segment");
        let mut saw_full = false;
        for &(payload, header) in sizes {
            assert_eq!(header, TCP_HEADER_LEN);
            assert!(payload <= mss, "segment of {payload} bytes over {mss}");
            saw_full |= payload == mss;
        }
        assert!(saw_full, "no full segment: {sizes:?}");
    }

    fn assert_no_drops(pair: &Pair) {
        for link in [&pair.a_to_b, &pair.b_to_a] {
            assert_eq!((link.pool_empty, link.ring_full), (0, 0));
        }
    }

    #[switch_test_support::pinned_test]
    fn jumbo_pair_negotiates_8960_and_sends_full_segments() {
        with_eal(|eal| {
            let mut pair = sized_pair(eal, ["jmba", "jmbb"], [JUMBO, JUMBO]);
            let (handles, frames) = establish_sized(&mut pair, Side::A, BUFFER);
            // MSS = IP MTU 9000 - 20 - 20 on both sides.
            let offers = handshake_mss(&frames, Side::A);
            assert_eq!(offers, [Some(8960), Some(8960)]);
            let mss = usize::from(offers.into_iter().map(Option::unwrap).min().unwrap());
            for (from, seed) in [(Side::A, 1), (Side::B, 2)] {
                let sizes = transfer(&mut pair, &handles, from, &pattern(TRANSFER, seed));
                // A full segment is a 9014-byte frame: the whole MTU.
                assert_segments(&sizes, mss);
            }
            assert_no_drops(&pair);
            pair.close();
        });
    }

    fn host_path(addr: Ipv4Address, mtu: u16) -> PathMtu {
        PathMtu { prefix: Ipv4Cidr::new(addr, 32), mtu }
    }

    #[switch_test_support::pinned_test]
    fn path_rule_caps_active_syn_mss_and_segments() {
        with_eal(|eal| {
            let paths = [host_path(Side::B.ip(), 1500)];
            let mut pair = sized_pair_with_paths(eal, ["pmtua", "pmtub"], [JUMBO, JUMBO], None, [&paths, &[]]);
            let (handles, frames) = establish_sized(&mut pair, Side::A, BUFFER);
            assert_eq!(handshake_mss(&frames, Side::A), [Some(1460), Some(8960)]);
            for (from, seed) in [(Side::A, 7), (Side::B, 8)] {
                assert_segments(&transfer(&mut pair, &handles, from, &pattern(TRANSFER, seed)), 1460);
            }
            assert_no_drops(&pair);
            pair.close();
        });
    }

    #[switch_test_support::pinned_test]
    fn path_rule_caps_passive_synack_mss_from_syn_source() {
        with_eal(|eal| {
            let paths = [host_path(Side::A.ip(), 1500)];
            for (cap, expected) in [(None, 1460), (Some(1000), 1000)] {
                let mut pair = sized_pair_with_paths(
                    eal, ["pmpasa", "pmpasb"], [JUMBO, JUMBO], cap, [&[], &paths],
                );
                let mut socket = tcp_socket_sized(BUFFER);
                socket.mss_cap = cap;
                let server = pair.b.add_tcp(socket).unwrap();
                pair.b.listen(&server, SERVER_PORT).unwrap();
                let client = pair.a.add_tcp(tcp_socket_sized(BUFFER)).unwrap();
                pair.a.connect(&client, IpEndpoint::new(Side::B.ip().into(), SERVER_PORT), CLIENT_PORT)
                    .unwrap();
                let handles = [client, server];
                let mut frames = Vec::new();
                pair.drive(
                    |dir, frame| frames.push((dir, frame.to_vec())),
                    |a, b| {
                        if a.tcp(&handles[0]).state() == State::Established
                            && b.tcp(&handles[1]).state() == State::Established
                        {
                            App::Done
                        } else {
                            App::Idle
                        }
                    },
                );
                assert_eq!(handshake_mss(&frames, Side::A), [Some(8960), Some(expected)]);
                let syn_ack = segment(&frames[3].1, Side::B);
                assert_eq!(usize::from(syn_ack.window_len), BUFFER);
                for (from, seed) in [(Side::A, 11), (Side::B, 12)] {
                    assert_segments(
                        &transfer(&mut pair, &handles, from, &pattern(TRANSFER, seed)),
                        usize::from(expected),
                    );
                }
                assert_no_drops(&pair);
                pair.close();
            }
        });
    }

}
