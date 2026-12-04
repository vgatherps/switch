use super::*;
use crate::iface::SocketHandle;
use crate::socket::tcp;
use crate::tests::TestingDevice;

const LOCAL: Ipv4Address = Ipv4Address::new(192, 168, 1, 1);
const PEER: Ipv4Address = Ipv4Address::new(192, 168, 1, 2);
const LOCAL_MAC: EthernetAddress = EthernetAddress([2, 0, 0, 0, 0, 1]);
const PEER_MAC: EthernetAddress = EthernetAddress([2, 0, 0, 0, 0, 2]);
const NEW_MAC: EthernetAddress = EthernetAddress([2, 0, 0, 0, 0, 3]);

struct Peer {
    iface: Interface,
    sockets: TcpSet<'static>,
    device: TestingDevice,
    local: Ipv4Address,
    local_port: u16,
    remote: Ipv4Address,
    remote_port: u16,
    mac: EthernetAddress,
    handle: SocketHandle,
    ack: TcpSeqNumber,
    frames: Vec<Vec<u8>>,
}

fn tcp_frame_to(
    local: Ipv4Address,
    local_mac: EthernetAddress,
    remote: Ipv4Address,
    mac: EthernetAddress,
    tcp: TcpRepr,
) -> Vec<u8> {
    let ip = Ipv4Repr {
        src_addr: remote,
        dst_addr: local,
        next_header: IpProtocol::Tcp,
        payload_len: tcp.buffer_len(),
        hop_limit: 64,
    };
    let caps = ChecksumCapabilities::default();
    let mut bytes = vec![0; EthernetFrame::<&[u8]>::buffer_len(ip.buffer_len() + tcp.buffer_len())];
    let mut eth = EthernetFrame::new_unchecked(&mut bytes);
    eth.set_src_addr(mac);
    eth.set_dst_addr(local_mac);
    eth.set_ethertype(EthernetProtocol::Ipv4);
    ip.emit(&mut Ipv4Packet::new_unchecked(eth.payload_mut()), &caps);
    tcp.emit(
        &mut TcpPacket::new_unchecked(&mut eth.payload_mut()[ip.buffer_len()..]),
        &remote.into(),
        &local.into(),
        &caps,
    );
    bytes
}

fn reply(control: TcpControl, ack: TcpSeqNumber) -> TcpRepr<'static> {
    TcpRepr {
        src_port: 80,
        dst_port: 40000,
        control,
        seq_number: TcpSeqNumber(100),
        ack_number: Some(ack),
        window_len: 4096,
        window_scale: None,
        max_seg_size: Some(512),
        sack_permitted: false,
        sack_ranges: [None; 3],
        timestamp: None,
        payload: &[],
    }
}

impl Peer {
    fn new(capacity: usize, remote: Ipv4Address, gateway: Option<Ipv4Address>) -> Self {
        Self::configured(capacity, remote, gateway, |_, _| {})
    }

    fn configured(
        capacity: usize,
        remote: Ipv4Address,
        gateway: Option<Ipv4Address>,
        configure: impl FnOnce(&mut Interface, &mut tcp::Socket<'static>),
    ) -> Self {
        Self::configured_with_syn(capacity, remote, gateway, configure, |_| {})
    }

    fn configured_with_syn(
        capacity: usize,
        remote: Ipv4Address,
        gateway: Option<Ipv4Address>,
        configure: impl FnOnce(&mut Interface, &mut tcp::Socket<'static>),
        configure_syn: impl FnOnce(&mut TcpRepr<'static>),
    ) -> Self {
        let mut device = TestingDevice::new(Medium::Ethernet);
        let mut config = Config::new(LOCAL_MAC.into());
        config.neighbor_capacity = capacity;
        let mut iface = Interface::new(config, &mut device, Instant::ZERO);
        iface.update_ip_addrs(|addrs| addrs.push(IpCidr::new(LOCAL.into(), 24)).unwrap());
        if let Some(gateway) = gateway {
            iface.set_ipv4_gateway(Some(gateway));
        }
        let mut sockets = TcpSet::new(64);
        let mut socket = tcp::Socket::test_socket(4096, 4096);
        socket.set_ack_delay(None);
        configure(&mut iface, &mut socket);
        let handle = sockets.add(socket);
        let mut peer = Self {
            iface,
            sockets,
            device,
            local: LOCAL,
            local_port: 40000,
            remote,
            remote_port: 80,
            mac: PEER_MAC,
            handle,
            ack: TcpSeqNumber(0),
            frames: Vec::new(),
        };
        peer.arp(0, gateway.unwrap_or(remote), PEER_MAC);
        peer.connect_with_syn(0, configure_syn);
        peer
    }

    fn ingress(&mut self, millis: i64, bytes: Vec<u8>) {
        self.device.rx_queue.push_back(bytes);
        assert_eq!(
            self.iface.poll_ingress_single(
                Instant::from_millis(millis),
                &mut self.device,
                &mut self.sockets
            ),
            PollIngressSingleResult::SocketStateChanged,
        );
        assert!(self.device.rx_queue.is_empty());
        assert!(self.device.tx_queue.is_empty());
    }

    fn arp(&mut self, millis: i64, ip: Ipv4Address, mac: EthernetAddress) {
        let arp = ArpRepr::EthernetIpv4 {
            operation: ArpOperation::Reply,
            source_hardware_addr: mac,
            source_protocol_addr: ip,
            target_hardware_addr: LOCAL_MAC,
            target_protocol_addr: LOCAL,
        };
        let mut bytes = vec![0; EthernetFrame::<&[u8]>::buffer_len(arp.buffer_len())];
        let mut eth = EthernetFrame::new_unchecked(&mut bytes);
        eth.set_src_addr(mac);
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

    fn take_tcp(&mut self, control: TcpControl, payload: &[u8]) -> TcpSeqNumber {
        let bytes = self.device.tx_queue.pop_front().expect("missing TCP frame");
        let eth = EthernetFrame::new_checked(&bytes).unwrap();
        assert_eq!(eth.ethertype(), EthernetProtocol::Ipv4);
        assert_eq!(
            (eth.src_addr(), eth.dst_addr()),
            (self.iface.hardware_addr().ethernet_or_panic(), self.mac)
        );
        let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
        assert!(ip.verify_checksum());
        assert_eq!((ip.src_addr(), ip.dst_addr()), (self.local, self.remote));
        let mut caps = ChecksumCapabilities::ignored();
        let packet = TcpPacket::new_checked(ip.payload()).unwrap();
        if self.iface.inner.caps.checksum.tcp.tx() {
            caps.tcp = crate::phy::Checksum::Both;
        } else {
            assert_eq!(packet.checksum(), 0);
        }
        let tcp = TcpRepr::parse(&packet, &self.local.into(), &self.remote.into(), &caps).unwrap();
        assert_eq!(
            (tcp.src_port, tcp.dst_port),
            (self.local_port, self.remote_port)
        );
        assert_eq!((tcp.control, tcp.payload), (control, payload));
        let ack = tcp.seq_number + tcp.segment_len();
        self.frames.push(bytes);
        ack
    }

    fn take_generic_tcp(&mut self, control: TcpControl, payload: &[u8]) -> TcpSeqNumber {
        let ack = self.take_tcp(control, payload);
        assert_generic_frame(&mut self.iface, self.frames.last().unwrap());
        ack
    }

    fn frame(&self, tcp: TcpRepr) -> Vec<u8> {
        tcp_frame_to(
            self.local,
            self.iface.hardware_addr().ethernet_or_panic(),
            self.remote,
            self.mac,
            tcp,
        )
    }

    fn connect_with_syn(&mut self, millis: i64, configure_syn: impl FnOnce(&mut TcpRepr<'static>)) {
        self.sockets.connect(self.handle,
                self.iface.context(),
                (self.remote, self.remote_port),
                (self.local, self.local_port),
            )
            .unwrap();
        self.egress(millis);
        let ack = self.take_generic_tcp(TcpControl::Syn, &[]);
        if self.sockets.item_at_mut(0).unwrap().meta.next_hop.is_some() {
            assert!(self.sockets.item_at_mut(0).unwrap().meta.tcp_template.is_some());
        }
        assert!(self.device.tx_queue.is_empty());
        let mut syn = self.reply(TcpControl::Syn, ack);
        configure_syn(&mut syn);
        self.ingress(millis, self.frame(syn));
        assert_eq!(
            self.sockets.get(self.handle).state(),
            tcp::State::Established
        );
        self.egress(millis);
        self.ack = self.take_generic_tcp(TcpControl::None, &[]);
        assert!(self.device.tx_queue.is_empty());
    }

    fn send(&mut self, millis: i64) {
        assert_eq!(
            self.sockets
                .get_mut(self.handle)
                .send_slice(&[0x5a])
                .unwrap(),
            1
        );
        self.egress(millis);
    }

    fn acknowledge(&mut self, millis: i64) {
        let mut tcp = self.reply(TcpControl::None, self.ack);
        tcp.seq_number = TcpSeqNumber(101);
        self.ingress(millis, self.frame(tcp));
        assert_eq!(self.sockets.get(self.handle).send_queue(), 0);
    }

    fn reply(&self, control: TcpControl, ack: TcpSeqNumber) -> TcpRepr<'static> {
        let mut tcp = reply(control, ack);
        tcp.src_port = self.remote_port;
        tcp.dst_port = self.local_port;
        tcp
    }

    fn take_arp_request(&mut self, target: Ipv4Address) {
        let bytes = self
            .device
            .tx_queue
            .pop_front()
            .expect("missing ARP request");
        let eth = EthernetFrame::new_checked(&bytes).unwrap();
        assert_eq!(eth.ethertype(), EthernetProtocol::Arp);
        assert_eq!(eth.dst_addr(), EthernetAddress::BROADCAST);
        assert_eq!(
            ArpRepr::parse(&ArpPacket::new_checked(eth.payload()).unwrap()).unwrap(),
            ArpRepr::EthernetIpv4 {
                operation: ArpOperation::Request,
                source_hardware_addr: LOCAL_MAC,
                source_protocol_addr: LOCAL,
                target_hardware_addr: EthernetAddress::BROADCAST,
                target_protocol_addr: target,
            }
        );
        assert!(self.device.tx_queue.is_empty());
    }
}

#[test]
fn established_frames_use_template() {
    let mut peer = Peer::new(2, PEER, None);
    assert_eq!(peer.frames.len(), 2);
    let payload = vec![0x5a; 1536];
    assert_eq!(
        peer.sockets
            .get_mut(peer.handle)
            .send_slice(&payload)
            .unwrap(),
        payload.len()
    );
    peer.egress(1);
    for control in [TcpControl::None, TcpControl::None, TcpControl::Psh] {
        peer.ack = peer.take_tcp(control, &payload[..512]);
    }
    assert!(peer.device.tx_queue.is_empty());
    peer.acknowledge(2);
    peer.egress(2);
    assert!(peer.device.tx_queue.is_empty());
    for frame in &peer.frames {
        assert_generic_frame(&mut peer.iface, frame);
    }
}

#[test]
fn passive_handshake_seeds_template_for_first_data() {
    let mut peer = Peer::new(2, PEER, None);
    peer.sockets.abort(peer.handle);
    peer.egress(1);
    peer.take_generic_tcp(TcpControl::Rst, &[]);
    peer.sockets.listen(peer.handle, (LOCAL, 40000)).unwrap();
    peer.sockets.item_at_mut(0).unwrap().meta.tcp_template = None;
    let mut syn = peer.reply(TcpControl::Syn, TcpSeqNumber(0));
    syn.ack_number = None;
    peer.ingress(2, peer.frame(syn));
    peer.egress(2);
    let ack = peer.take_generic_tcp(TcpControl::Syn, &[]);
    assert!(peer.sockets.item_at_mut(0).unwrap().meta.tcp_template.is_some());
    let mut ack = peer.reply(TcpControl::None, ack);
    ack.seq_number = TcpSeqNumber(101);
    ack.max_seg_size = None;
    peer.ingress(3, peer.frame(ack));
    assert_eq!(peer.sockets.get(peer.handle).state(), tcp::State::Established);
    peer.send(3);
    peer.take_generic_tcp(TcpControl::Psh, &[0x5a]);
    assert!(peer.device.tx_queue.is_empty());
}

/// An expired entry sends to its cached MAC and probes once per lifetime; an unanswered probe
/// leaves it usable, so the retransmit after 63 s still goes out with no ARP.
#[test]
fn expired_entry_probes_once_and_keeps_sending() {
    let mut peer = Peer::new(2, PEER, None);
    peer.send(60_001);
    peer.take_tcp(TcpControl::Psh, &[0x5a]);
    peer.take_arp_request(PEER);
    peer.egress(63_001);
    peer.take_tcp(TcpControl::Psh, &[0x5a]);
    assert!(peer.device.tx_queue.is_empty());
}

mod invalidation {
    use super::*;

    impl Peer {
        fn warm(&mut self) {
            self.data(1);
        }

        fn data(&mut self, millis: i64) {
            self.send(millis);
            self.check_data(millis);
        }

        fn check_data(&mut self, millis: i64) {
            self.ack = self.take_generic_tcp(TcpControl::Psh, &[0x5a]);
            assert!(self.device.tx_queue.is_empty());
            self.acknowledge(millis);
        }

        fn recover(&mut self, millis: i64) {
            self.arp(millis, self.remote, self.mac);
            self.egress(millis);
            self.check_data(millis);
            self.data(millis + 1);
        }

        fn assert_layout(&self, hop_limit: u8, header_len: u8) {
            let frame = self.frames.last().unwrap();
            let ip = Ipv4Packet::new_checked(&frame[14..]).unwrap();
            assert_eq!(ip.hop_limit(), hop_limit);
            let tcp = TcpPacket::new_checked(ip.payload()).unwrap();
            assert_eq!(tcp.header_len(), header_len);
        }
    }

    #[test]
    fn template_follows_arp_mac_change() {
        let mut peer = Peer::new(2, PEER, None);
        peer.warm();
        peer.arp(2, PEER, NEW_MAC);
        peer.mac = NEW_MAC;
        peer.data(2);
        peer.data(3);
    }

    #[test]
    fn template_dropped_on_neighbor_expiry() {
        let mut peer = Peer::new(2, PEER, None);
        peer.warm();
        peer.send(60_002);
        peer.ack = peer.take_generic_tcp(TcpControl::Psh, &[0x5a]);
        peer.take_arp_request(PEER);
        peer.acknowledge(60_002);
        peer.data(60_003);
    }

    #[test]
    fn template_dropped_on_eviction() {
        let mut peer = Peer::new(1, PEER, None);
        peer.warm();
        peer.arp(2, Ipv4Address::new(192, 168, 1, 3), NEW_MAC);
        peer.send(2);
        peer.take_arp_request(PEER);
        peer.recover(3);
    }

    #[test]
    fn template_dropped_on_flush() {
        let mut peer = Peer::new(2, PEER, None);
        peer.warm();
        peer.iface.update_ip_addrs(|_| {});
        peer.send(2);
        peer.take_arp_request(PEER);
        peer.recover(3);
    }

    #[test]
    fn template_follows_route_change() {
        let remote = Ipv4Address::new(198, 51, 100, 2);
        let gateway2 = Ipv4Address::new(192, 168, 1, 3);
        let mut peer = Peer::configured(2, remote, Some(PEER), |iface, _| {
            iface
                .inner
                .neighbor_cache
                .fill(gateway2.into(), NEW_MAC.into(), Instant::ZERO);
        });
        peer.warm();
        peer.iface.set_ipv4_gateway(Some(gateway2));
        peer.mac = NEW_MAC;
        peer.data(2);
        peer.data(3);
    }

    #[test]
    fn sack_ack_uses_template() {
        let mut peer = Peer::configured_with_syn(2, PEER, None, |_, _| {}, |syn| {
            syn.sack_permitted = true;
        });
        peer.warm();
        peer.assert_layout(64, 20);
        let mut data = peer.reply(TcpControl::None, peer.ack);
        data.seq_number = TcpSeqNumber(102);
        data.max_seg_size = None;
        data.payload = b"x";
        peer.device.rx_queue.push_back(peer.frame(data));
        assert_eq!(
            peer.iface.poll_ingress_single(
                Instant::from_millis(2),
                &mut peer.device,
                &mut peer.sockets,
            ),
            PollIngressSingleResult::SocketStateChanged,
        );
        peer.take_generic_tcp(TcpControl::None, &[]);
        assert!(peer.device.rx_queue.is_empty());
        assert!(peer.device.tx_queue.is_empty());
        peer.assert_layout(64, 32);
        let frame = peer.frames.last().unwrap();
        let ip = Ipv4Packet::new_checked(&frame[14..]).unwrap();
        let tcp = TcpRepr::parse(
            &TcpPacket::new_checked(ip.payload()).unwrap(),
            &peer.local.into(),
            &peer.remote.into(),
            &ChecksumCapabilities::default(),
        )
        .unwrap();
        assert_eq!(tcp.ack_number, Some(TcpSeqNumber(101)));
        assert_eq!(tcp.sack_ranges, [Some((102, 103)), None, None]);
        assert_eq!(tcp.timestamp, None);
        peer.data(3);
        peer.assert_layout(64, 20);
    }

    mod producers {
        use super::*;

        impl Peer {
            fn expect_frame(
                &mut self,
                control: TcpControl,
                seq: TcpSeqNumber,
                ack: TcpSeqNumber,
                payload: &[u8],
            ) {
                let bytes = self.device.tx_queue.pop_front().expect("missing TCP frame");
                assert_generic_frame(&mut self.iface, &bytes);
                let eth = EthernetFrame::new_checked(&bytes).unwrap();
                assert_eq!(
                    (eth.src_addr(), eth.dst_addr()),
                    (self.iface.hardware_addr().ethernet_or_panic(), self.mac)
                );
                let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
                assert_eq!((ip.src_addr(), ip.dst_addr()), (self.local, self.remote));
                let tcp = TcpPacket::new_checked(ip.payload()).unwrap();
                assert_eq!(
                    (tcp.src_port(), tcp.dst_port()),
                    (self.local_port, self.remote_port)
                );
                assert_eq!(tcp.seq_number(), seq);
                assert_eq!(tcp.ack_number(), ack);
                assert!(tcp.ack());
                assert!(!tcp.syn());
                assert_eq!(tcp.fin(), control == TcpControl::Fin);
                assert_eq!(tcp.rst(), control == TcpControl::Rst);
                assert_eq!(tcp.psh(), control == TcpControl::Psh);
                assert!(!tcp.urg());
                assert_eq!(tcp.urgent_at(), 0);
                assert!(!tcp.ece());
                assert!(!tcp.cwr());
                assert!(!tcp.ns());
                assert_eq!(tcp.payload(), payload);
                self.frames.push(bytes);
            }

            /// The socket's own next timer, in milliseconds.
            fn socket_deadline_millis(&self) -> i64 {
                match self.sockets.get(self.handle).poll_at() {
                    PollAt::Time(deadline) => deadline.total_millis(),
                    other => panic!("expected a socket timer, got {other:?}"),
                }
            }
        }

        #[test]
        fn rto_retransmission_uses_template() {
            let mut peer = Peer::new(2, PEER, None);
            peer.warm();
            let seq = peer.ack;
            peer.send(2);
            peer.expect_frame(TcpControl::Psh, seq, TcpSeqNumber(101), &[0x5a]);
            assert!(peer.device.tx_queue.is_empty());
            let due = peer.socket_deadline_millis();
            assert!(due > 2);
            for millis in 3..due {
                peer.egress(millis);
                assert!(peer.device.tx_queue.is_empty());
            }
            peer.egress(due);
            peer.expect_frame(TcpControl::Psh, seq, TcpSeqNumber(101), &[0x5a]);
            assert!(peer.device.tx_queue.is_empty());
            assert_eq!(peer.sockets.get(peer.handle).send_queue(), 1);
        }

        #[test]
        fn fast_retransmission_uses_template() {
            let mut peer = Peer::new(2, PEER, None);
            peer.warm();
            let seq = peer.ack;
            peer.send(2);
            peer.expect_frame(TcpControl::Psh, seq, TcpSeqNumber(101), &[0x5a]);
            assert!(peer.device.tx_queue.is_empty());
            for millis in 3..=5 {
                let mut ack = peer.reply(TcpControl::None, seq);
                ack.seq_number = TcpSeqNumber(101);
                ack.max_seg_size = None;
                peer.ingress(millis, peer.frame(ack));
                peer.egress(millis);
                if millis < 5 {
                    assert!(peer.device.tx_queue.is_empty());
                }
            }
            peer.expect_frame(TcpControl::Psh, seq, TcpSeqNumber(101), &[0x5a]);
            assert!(peer.device.tx_queue.is_empty());
            assert_eq!(peer.sockets.get(peer.handle).send_queue(), 1);
        }

        #[test]
        fn offload_caps_frames_match_generic() {
            let mut peer = Peer::configured(2, PEER, None, |iface, _| {
                iface.inner.caps.checksum.tcp = crate::phy::Checksum::Rx;
            });
            peer.warm();
            let seq = peer.ack;
            peer.send(2);
            peer.expect_frame(TcpControl::Psh, seq, TcpSeqNumber(101), &[0x5a]);
            assert!(peer.device.tx_queue.is_empty());
            let mut data = peer.reply(TcpControl::Psh, seq + 1);
            data.seq_number = TcpSeqNumber(101);
            data.max_seg_size = None;
            data.payload = b"rx";
            peer.ingress(3, peer.frame(data));
            peer.egress(3);
            peer.expect_frame(TcpControl::None, seq + 1, TcpSeqNumber(103), &[]);
            assert!(peer.device.tx_queue.is_empty());
            for frame in &peer.frames {
                let ip = Ipv4Packet::new_checked(&frame[14..]).unwrap();
                let tcp = TcpPacket::new_checked(ip.payload()).unwrap();
                assert_eq!(tcp.checksum(), 0);
            }
        }
    }
}
