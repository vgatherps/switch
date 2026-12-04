use super::*;
use std::rc::Rc;
use core::cell::Cell;
use std::collections::VecDeque;

use crate::iface::{PathMtu, PathMtus, UdpConfig, UdpHandle, UdpSendError, UdpSet};
use crate::phy::{Checksum, RxBuf};

const LOCAL: Ipv4Address = Ipv4Address::new(192, 168, 1, 1);
const REMOTE: Ipv4Address = Ipv4Address::new(192, 168, 1, 2);
const PORT: u16 = 1234;
const PEER_PORT: u16 = 4321;
const ETH_LEN: usize = EthernetFrame::<&[u8]>::header_len();
const IP_LEN: usize = 20;
const LOCAL_MAC: EthernetAddress = EthernetAddress([2; 6]);
const REMOTE_MAC: EthernetAddress = EthernetAddress([4; 6]);

struct FrameToken {
    frame: RxBuf,
    meta: PacketMeta,
}

impl RxToken for FrameToken {
    fn into_buf(self) -> RxBuf {
        self.frame
    }

    fn meta(&self) -> PacketMeta {
        self.meta
    }
}

struct ReplyToken<'a>(&'a mut Vec<Vec<u8>>);

impl TxToken for ReplyToken<'_> {
    fn consume<R, F>(self, len: usize, f: F) -> R
    where
        F: FnOnce(&mut [u8]) -> R,
    {
        let mut bytes = vec![0xa5; len];
        let result = f(&mut bytes);
        self.0.push(bytes);
        result
    }
}

struct ReplyFrameToken<'a>(&'a mut Vec<Vec<u8>>);

impl crate::phy::FrameToken for ReplyFrameToken<'_> {
    fn consume(
        self,
        frame: crate::phy::ImmutableFrame,
        header_len: usize,
        _: Option<crate::phy::TxChecksum>,
    ) {
        self.0.push(unsafe { crate::phy::frame_packet(&frame, header_len) }.to_vec());
    }

    fn consume_retain(
        self,
        frame: crate::phy::ImmutableFrame,
        header_len: usize,
        _: Option<crate::phy::TxChecksum>,
    ) -> crate::phy::ImmutableFrame {
        self.0.push(unsafe { crate::phy::frame_packet(&frame, header_len) }.to_vec());
        frame
    }
}

struct UdpDevice {
    rx: VecDeque<FrameToken>,
    tx: Vec<Vec<u8>>,
    releases: Rc<Cell<usize>>,
    caps: DeviceCapabilities,
    tx_left: Option<usize>,
}

impl Device for UdpDevice {
    type RxToken<'a> = FrameToken;
    type TxToken<'a> = ReplyToken<'a>;
    type FrameToken<'a> = ReplyFrameToken<'a>;

    fn receive(&mut self, _: Instant) -> Option<FrameToken> {
        self.rx.pop_front()
    }

    fn transmit(&mut self, _: Instant) -> Option<ReplyToken<'_>> {
        if let Some(left) = &mut self.tx_left {
            if *left == 0 {
                return None;
            }
            *left = left.checked_sub(1).expect("TX token count underflow");
        }
        Some(ReplyToken(&mut self.tx))
    }

    fn transmit_frame(&mut self, _: Instant) -> Option<ReplyFrameToken<'_>> {
        if let Some(left) = &mut self.tx_left {
            if *left == 0 {
                return None;
            }
            *left = left.checked_sub(1).expect("TX token count underflow");
        }
        Some(ReplyFrameToken(&mut self.tx))
    }

    fn capabilities(&self) -> DeviceCapabilities {
        self.caps.clone()
    }
}

struct Test {
    iface: Interface,
    tcp: TcpSet<'static>,
    udp: UdpSet,
    handle: UdpHandle,
    device: UdpDevice,
}

impl Test {
    fn new(capacity: usize) -> Self {
        Self::with_config(UdpConfig {
            port: PORT,
            local_addr: None,
            rx_queue: capacity,
            tx_checksum: true,
            broadcast: false,
        })
    }

    fn with_config(config: UdpConfig) -> Self {
        Self::bound(&[], &[config], 0).0
    }

    /// An interface that also owns `owned` (/32 each), with `configs`' sockets added in order and
    /// room for `spare` more; `handle` is the first.
    fn bound(owned: &[Ipv4Address], configs: &[UdpConfig], spare: usize) -> (Self, Vec<UdpHandle>) {
        let (mut iface, tcp, device) = setup(Medium::Ethernet);
        let owned: Vec<_> = owned.iter().map(|&addr| Ipv4Cidr::new(addr, 32)).collect();
        iface.set_owned_ipv4(
            crate::iface::OwnedIpv4::new(&owned, Ipv4Cidr::new(LOCAL, 24), None).unwrap(),
        );
        // Room for the largest datagram `with_path_mtus` allows: 9000 - 28.
        let mut udp = UdpSet::new(configs.len() + spare, crate::tests::tx_test_source(8972));
        let handles: Vec<_> = configs.iter().map(|&config| udp.add(&iface, config).unwrap()).collect();
        let handle = handles[0];
        let test = Self {
            iface,
            tcp,
            udp,
            handle,
            device: UdpDevice {
                rx: VecDeque::new(),
                tx: Vec::new(),
                releases: Rc::new(Cell::new(0)),
                caps: device.capabilities(),
                tx_left: None,
            },
        };
        (test, handles)
    }

    fn with_path_mtus(rules: &[PathMtu]) -> Self {
        let mut test = Self::new(1);
        let mtu = 9000usize.checked_add(ETH_LEN).expect("device MTU overflow");
        test.device.caps.max_transmission_unit = mtu;
        test.iface.inner.caps.max_transmission_unit = mtu;
        test.iface.set_path_mtus(
            PathMtus::new(rules, Ipv4Cidr::new(LOCAL, 24), 9000).unwrap(),
        );
        test
    }

    fn receive(&mut self, bytes: Vec<u8>, verified: bool) -> usize {
        let frame = RxBuf::counted_frame(bytes, 0, self.device.releases.clone());
        let ptr = frame.as_slice().as_ptr() as usize;
        self.device.rx.push_back(FrameToken {
            frame,
            meta: PacketMeta {
                l4_checksum_verified: verified,
                ..PacketMeta::default()
            },
        });
        assert_eq!(
            self.iface.poll_ingress_single_udp(
                Instant::ZERO,
                &mut self.device,
                &mut self.tcp,
                &mut self.udp,
            ),
            PollIngressSingleResult::SocketStateChanged,
        );
        assert!(self.udp.pending_rx_attach.is_none());
        ptr
    }

    fn recv(&mut self) -> Option<crate::iface::UdpDatagram> {
        self.udp.get_mut(self.handle).recv()
    }

    fn send(&mut self, to: Option<IpEndpoint>, payload: &[u8]) -> Result<(), UdpSendError> {
        self.iface
            .udp_send(&mut self.device, &mut self.udp, self.handle, to, payload)
    }
}

fn ethernet(ip: Vec<u8>) -> Vec<u8> {
    let mut bytes = vec![0; ETH_LEN + ip.len()];
    let mut frame = EthernetFrame::new_unchecked(&mut bytes[..]);
    EthernetRepr {
        src_addr: EthernetAddress([0x02, 0, 0, 0, 0, 2]),
        dst_addr: EthernetAddress([0x02, 0x02, 0x02, 0x02, 0x02, 0x02]),
        ethertype: EthernetProtocol::Ipv4,
    }
    .emit(&mut frame);
    frame.payload_mut().copy_from_slice(&ip);
    bytes
}

fn datagram(payload: &[u8], dst: Ipv4Address, src_port: u16) -> Vec<u8> {
    let udp = UdpRepr {
        src_port,
        dst_port: PORT,
    };
    let ip = Ipv4Repr {
        src_addr: REMOTE,
        dst_addr: dst,
        next_header: IpProtocol::Udp,
        payload_len: udp.header_len() + payload.len(),
        hop_limit: 64,
    };
    let mut bytes = vec![0; ip.buffer_len() + ip.payload_len];
    ip.emit(
        &mut Ipv4Packet::new_unchecked(&mut bytes[..]),
        &ChecksumCapabilities::default(),
    );
    udp.emit(
        &mut UdpPacket::new_unchecked(&mut bytes[ip.buffer_len()..]),
        &REMOTE.into(),
        &dst.into(),
        payload.len(),
        |out| out.copy_from_slice(payload),
        &ChecksumCapabilities::default(),
    );
    ethernet(bytes)
}

fn udp_packet(bytes: &mut [u8]) -> UdpPacket<&mut [u8]> {
    UdpPacket::new_unchecked(&mut bytes[ETH_LEN + IP_LEN..])
}

#[test]
fn malformed_length_dropped() {
    let mut test = Test::new(1);
    for len in [7, 100] {
        let mut bytes = datagram(b"bad", LOCAL, PEER_PORT);
        udp_packet(&mut bytes).set_len(len);
        test.receive(bytes, true);
    }
    assert!(test.recv().is_none());
    assert_eq!(test.device.releases.get(), 2);
}

#[test]
fn broadcast_delivered() {
    let mut test = Test::new(1);
    for dst in [Ipv4Address::BROADCAST, Ipv4Address::new(192, 168, 1, 255)] {
        test.receive(datagram(b"broadcast", dst, PEER_PORT), false);
        let received = test.recv().unwrap();
        assert_eq!(received.payload(), b"broadcast");
        assert_eq!(received.dst_addr(), dst);
        drop(received);
    }
    assert!(!test.udp.get(test.handle).config().broadcast);
}

#[test]
fn queue_full_drops_newest_counted() {
    let mut test = Test::new(1);
    test.receive(datagram(b"first", LOCAL, PEER_PORT), false);
    test.receive(datagram(b"second", LOCAL, PEER_PORT), false);
    assert_eq!(test.udp.get(test.handle).rx_queued(), 1);
    assert_eq!(test.udp.get(test.handle).stats().rx_dropped_full, 1);
    assert_eq!(test.device.releases.get(), 1);
    assert_eq!(test.recv().unwrap().payload(), b"first");
}

#[test]
fn held_datagram_keeps_credit() {
    let mut test = Test::new(1);
    test.receive(datagram(b"held", LOCAL, PEER_PORT), false);
    let held = test.recv().unwrap();
    assert_eq!(test.udp.get(test.handle).rx_queued(), 0);
    test.receive(datagram(b"blocked", LOCAL, PEER_PORT), false);
    assert!(test.recv().is_none());
    assert_eq!(test.udp.get(test.handle).stats().rx_dropped_full, 1);
    assert_eq!(test.device.releases.get(), 1);
    drop(held);
    assert_eq!(test.device.releases.get(), 2);
    test.receive(datagram(b"next", LOCAL, PEER_PORT), false);
    assert_eq!(test.recv().unwrap().payload(), b"next");
}

#[test]
fn fifo_order() {
    let mut test = Test::new(3);
    for payload in [b"one", b"two", b"tri"] {
        test.receive(datagram(payload, LOCAL, PEER_PORT), false);
    }
    assert_eq!(test.udp.get(test.handle).rx_queued(), 3);
    assert_eq!(test.recv().unwrap().payload(), b"one");
    test.receive(datagram(b"four", LOCAL, PEER_PORT), false);
    for payload in [b"two".as_slice(), b"tri", b"four"] {
        assert_eq!(test.recv().unwrap().payload(), payload);
    }
    assert!(test.recv().is_none());
    assert_eq!(test.device.releases.get(), 4);
}

fn send_frame(dst: Ipv4Address, mac: EthernetAddress, payload: &[u8], checksum: bool) -> Vec<u8> {
    let mut caps = ChecksumCapabilities::default();
    if !checksum {
        caps.udp = Checksum::None;
    }
    send_frame_caps(dst, mac, payload, &caps)
}

fn send_frame_caps(
    dst: Ipv4Address,
    mac: EthernetAddress,
    payload: &[u8],
    caps: &ChecksumCapabilities,
) -> Vec<u8> {
    send_frame_caps_port(dst, mac, PEER_PORT, payload, caps)
}

fn send_frame_caps_port(
    dst: Ipv4Address,
    mac: EthernetAddress,
    dst_port: u16,
    payload: &[u8],
    caps: &ChecksumCapabilities,
) -> Vec<u8> {
    send_frame_from(LOCAL, dst, mac, dst_port, payload, caps)
}

/// The generic emitters' frame for a datagram from `src:PORT`.
fn send_frame_from(
    src: Ipv4Address,
    dst: Ipv4Address,
    mac: EthernetAddress,
    dst_port: u16,
    payload: &[u8],
    caps: &ChecksumCapabilities,
) -> Vec<u8> {
    let udp = UdpRepr {
        src_port: PORT,
        dst_port,
    };
    let ip = Ipv4Repr {
        src_addr: src,
        dst_addr: dst,
        next_header: IpProtocol::Udp,
        payload_len: udp.header_len() + payload.len(),
        hop_limit: 64,
    };
    let mut bytes = vec![0; EthernetFrame::<&[u8]>::buffer_len(ip.buffer_len() + ip.payload_len)];
    let mut eth = EthernetFrame::new_unchecked(&mut bytes[..]);
    EthernetRepr {
        src_addr: LOCAL_MAC,
        dst_addr: mac,
        ethertype: EthernetProtocol::Ipv4,
    }
    .emit(&mut eth);
    ip.emit(&mut Ipv4Packet::new_unchecked(eth.payload_mut()), caps);
    udp.emit(
        &mut UdpPacket::new_unchecked(&mut eth.payload_mut()[ip.buffer_len()..]),
        &src.into(),
        &dst.into(),
        payload.len(),
        |out| out.copy_from_slice(payload),
        caps,
    );
    bytes
}

fn resolve(test: &mut Test, addr: Ipv4Address, mac: EthernetAddress) {
    test.iface
        .inner
        .neighbor_cache
        .fill(addr.into(), mac.into(), test.iface.inner.now);
}

#[test]
fn udp_template_matches_wire_emitter() {
    for ipv4_checksum in [Checksum::Both, Checksum::Rx] {
        for udp_checksum in [Checksum::Both, Checksum::Rx] {
            for tx_checksum in [true, false] {
                for len in [0, 1, 2, 3, 63, 64, 65, 1471, 1472] {
                    let mut test = Test::with_config(UdpConfig {
                        port: PORT,
                        local_addr: None,
                        rx_queue: 1,
                        tx_checksum,
                        broadcast: false,
                    });
                    test.iface.inner.caps.checksum.ipv4 = ipv4_checksum;
                    test.iface.inner.caps.checksum.udp = udp_checksum;
                    resolve(&mut test, REMOTE, REMOTE_MAC);
                    let caps = ChecksumCapabilities {
                        ipv4: ipv4_checksum,
                        udp: if tx_checksum && udp_checksum.tx() {
                            Checksum::Both
                        } else {
                            Checksum::None
                        },
                        ..ChecksumCapabilities::default()
                    };
                    let payload: Vec<u8> = (0..len).map(|n| (n % 251) as u8).collect();
                    assert!(test.udp.get(test.handle).template.is_none());
                    for _ in 0..2 {
                        assert_eq!(
                            test.send(Some(IpEndpoint::new(REMOTE.into(), PEER_PORT)), &payload),
                            Ok(())
                        );
                        assert!(test.udp.get(test.handle).template.is_some());
                    }
                    assert_eq!(test.device.tx.len(), 2);
                    assert_eq!(test.device.tx[0], test.device.tx[1]);
                    assert_eq!(
                        test.device.tx[1],
                        send_frame_caps(REMOTE, REMOTE_MAC, &payload, &caps)
                    );
                }
            }
        }
    }
}

#[test]
fn udp_template_computed_zero_checksum_is_ffff() {
    let mut test = Test::new(1);
    resolve(&mut test, REMOTE, REMOTE_MAC);
    let mut payload = [0; 2];
    let bytes = send_frame(REMOTE, REMOTE_MAC, &payload, true);
    let sum = UdpPacket::new_checked(&bytes[ETH_LEN + IP_LEN..])
        .unwrap()
        .checksum();
    assert_ne!(sum, 0xffff);
    payload.copy_from_slice(&sum.to_be_bytes());
    for _ in 0..2 {
        assert_eq!(
            test.send(Some(IpEndpoint::new(REMOTE.into(), PEER_PORT)), &payload),
            Ok(())
        );
    }
    assert_eq!(test.device.tx.len(), 2);
    assert_eq!(test.device.tx[0], test.device.tx[1]);
    let udp = UdpPacket::new_checked(&test.device.tx[1][ETH_LEN + IP_LEN..]).unwrap();
    assert_eq!(udp.checksum(), 0xffff);
    assert!(udp.verify_checksum(&LOCAL.into(), &REMOTE.into()));
    assert_eq!(
        test.device.tx[1],
        send_frame(REMOTE, REMOTE_MAC, &payload, true)
    );
}

#[test]
fn garp_changes_udp_template_destination() {
    let mut test = Test::new(1);
    resolve(&mut test, REMOTE, REMOTE_MAC);
    let peer = Some(IpEndpoint::new(REMOTE.into(), PEER_PORT));
    let payload = b"mac";
    for _ in 0..2 {
        assert_eq!(
            test.send(peer, payload),
            Ok(())
        );
        assert_eq!(
            test.device.tx,
            vec![send_frame(REMOTE, REMOTE_MAC, payload, true)]
        );
        test.device.tx.clear();
    }
    assert!(test.udp.get(test.handle).template.is_some());
    let new_mac = EthernetAddress([6; 6]);
    let changes = test.iface.inner.neighbor_cache.changes();
    test.receive(
        arp_frame(
            ArpRepr::EthernetIpv4 {
                operation: ArpOperation::Request,
                source_hardware_addr: new_mac,
                source_protocol_addr: REMOTE,
                target_hardware_addr: EthernetAddress::BROADCAST,
                target_protocol_addr: REMOTE,
            },
            new_mac,
            EthernetAddress::BROADCAST,
        ),
        false,
    );
    assert_eq!(test.iface.inner.neighbor_cache.changes(), changes + 1);
    assert!(test.device.tx.is_empty());
    for _ in 0..2 {
        assert_eq!(
            test.send(peer, payload),
            Ok(())
        );
        let frame = EthernetFrame::new_checked(test.device.tx[0].as_slice()).unwrap();
        assert_eq!(frame.dst_addr(), new_mac);
        assert_eq!(
            test.device.tx,
            vec![send_frame(REMOTE, new_mac, payload, true)]
        );
        test.device.tx.clear();
    }
}

#[test]
fn template_follows_dst_mac_expiry() {
    let mut test = Test::new(1);
    let peer = Some(IpEndpoint::new(REMOTE.into(), PEER_PORT));
    let payload = b"mac";
    let second_mac = EthernetAddress([6; 6]);
    let third_mac = EthernetAddress([8; 6]);
    for mac in [REMOTE_MAC, second_mac] {
        resolve(&mut test, REMOTE, mac);
        for _ in 0..2 {
            assert_eq!(
                test.send(peer, payload),
                Ok(())
            );
            assert_eq!(
                test.device.tx,
                vec![send_frame(REMOTE, mac, payload, true)]
            );
            test.device.tx.clear();
        }
    }
    test.iface.inner.set_now(Instant::from_millis(60_000));
    for probe in [true, false] {
        assert_eq!(
            test.send(peer, payload),
            Ok(())
        );
        let mut expected = vec![send_frame(REMOTE, second_mac, payload, true)];
        if probe {
            expected.push(arp_request(REMOTE));
        }
        assert_eq!(test.device.tx, expected);
        let ip_packet = Ipv4Packet::new_checked(&test.device.tx[0][ETH_LEN..]).unwrap();
        let ip_repr = Ipv4Repr::parse(&ip_packet, &ChecksumCapabilities::default()).unwrap();
        // The send past expiry does not refresh the template; the probe makes the entry fresh,
        // so the next send rebuilds it.
        assert_eq!(
            test.udp.get(test.handle).template.as_ref().unwrap().fits(
                test.iface.inner.neighbor_cache.changes(),
                LOCAL_MAC,
                &ip_repr,
                &UdpRepr {
                    src_port: PORT,
                    dst_port: PEER_PORT,
                },
            ),
            !probe
        );
        assert!(test.iface.inner.probe_owed.is_none());
        test.device.tx.clear();
    }
    test.receive(
        arp_frame(
            ArpRepr::EthernetIpv4 {
                operation: ArpOperation::Reply,
                source_hardware_addr: third_mac,
                source_protocol_addr: REMOTE,
                target_hardware_addr: LOCAL_MAC,
                target_protocol_addr: LOCAL,
            },
            third_mac,
            LOCAL_MAC,
        ),
        false,
    );
    assert!(test.device.tx.is_empty());
    for _ in 0..2 {
        assert_eq!(
            test.send(peer, payload),
            Ok(())
        );
        assert_eq!(
            test.device.tx,
            vec![send_frame(REMOTE, third_mac, payload, true)]
        );
        test.device.tx.clear();
    }
}

fn arp_frame(repr: ArpRepr, src: EthernetAddress, dst: EthernetAddress) -> Vec<u8> {
    let mut bytes = vec![0; EthernetFrame::<&[u8]>::buffer_len(repr.buffer_len())];
    let mut eth = EthernetFrame::new_unchecked(&mut bytes[..]);
    EthernetRepr {
        src_addr: src,
        dst_addr: dst,
        ethertype: EthernetProtocol::Arp,
    }
    .emit(&mut eth);
    repr.emit(&mut ArpPacket::new_unchecked(eth.payload_mut()));
    bytes
}

fn arp_request(addr: Ipv4Address) -> Vec<u8> {
    arp_frame(
        ArpRepr::EthernetIpv4 {
            operation: ArpOperation::Request,
            source_hardware_addr: LOCAL_MAC,
            source_protocol_addr: LOCAL,
            target_hardware_addr: EthernetAddress::BROADCAST,
            target_protocol_addr: addr,
        },
        LOCAL_MAC,
        EthernetAddress::BROADCAST,
    )
}

/// A send of `len` bytes to `to` fails with `error` and puts nothing but an ARP request on the
/// device.
fn assert_send_error(test: &mut Test, to: Option<IpEndpoint>, len: usize, error: UdpSendError) {
    assert_eq!(test.send(to, &vec![0; len]), Err(error));
    if error == UdpSendError::NeighborPending {
        let IpAddress::Ipv4(addr) = to.unwrap().addr;
        assert_eq!(test.device.tx, vec![arp_request(addr)]);
    } else {
        assert!(test.device.tx.is_empty());
    }
}

#[test]
fn udp_send_error_order() {
    let peer = IpEndpoint::new(REMOTE.into(), PEER_PORT);
    let mut test = Test::new(1);
    test.device.tx_left = Some(1);
    let local = Some(IpEndpoint::new(LOCAL.into(), PEER_PORT));
    assert_eq!(test.send(None, &[0; 1473]), Err(UdpSendError::NoDestination));
    assert_eq!(test.send(local, &[0; 1473]), Err(UdpSendError::Unaddressable));
    assert_eq!(test.send(Some(peer), &[0; 1473]), Err(UdpSendError::TooLarge));
    test.udp.get_mut(test.handle).connect(peer).unwrap();
    assert_eq!(
        test.send(Some(IpEndpoint::new(peer.addr, PEER_PORT + 1)), &[0; 1473]),
        Err(UdpSendError::PeerMismatch)
    );
    assert_eq!(test.send(local, &[0; 1473]), Err(UdpSendError::PeerMismatch));
    assert_eq!(test.send(None, &[0; 1473]), Err(UdpSendError::TooLarge));
    assert_eq!(test.device.tx_left, Some(1));
    assert!(test.device.tx.is_empty());
    assert_eq!(test.send(None, &[0; 1472]), Err(UdpSendError::NeighborPending));
    assert_eq!(test.device.tx_left, Some(0));
    assert_eq!(test.device.tx, vec![arp_request(REMOTE)]);
}

#[test]
fn broadcast_requires_opt_in() {
    for dst in [Ipv4Address::BROADCAST, Ipv4Address::new(192, 168, 1, 255)] {
        let to = Some(IpEndpoint::new(dst.into(), PEER_PORT));
        assert_send_error(&mut Test::new(1), to, 3, UdpSendError::Unaddressable);
        let mut test = Test::with_config(UdpConfig {
            port: PORT,
            local_addr: None,
            rx_queue: 1,
            tx_checksum: true,
            broadcast: true,
        });
        assert_eq!(
            test.send(to, b"all"),
            Ok(())
        );
        assert_eq!(
            test.device.tx,
            vec![send_frame(dst, EthernetAddress::BROADCAST, b"all", true)]
        );
        assert!(test.iface.inner.probe_owed.is_none());
    }
}

#[test]
fn udp_over_path_mtu_is_too_large_before_fill() {
    let mut test = Test::with_path_mtus(&[PathMtu {
        prefix: Ipv4Cidr::new(REMOTE, 32),
        mtu: 1500,
    }]);
    resolve(&mut test, REMOTE, REMOTE_MAC);
    let stats = test.udp.get(test.handle).stats();
    test.device.tx_left = Some(1);
    assert_send_error(
        &mut test,
        Some(IpEndpoint::new(REMOTE.into(), PEER_PORT)),
        1473,
        UdpSendError::TooLarge,
    );
    assert_eq!(test.device.tx_left, Some(1));
    assert_eq!(test.udp.get(test.handle).stats(), stats);
}

#[test]
fn gateway_sends_off_subnet_and_keeps_on_subnet_direct() {
    let mut test = Test::new(1);
    let gateway = Ipv4Address::new(192, 168, 1, 3);
    let gateway_mac = EthernetAddress([6; 6]);
    let remote = Ipv4Address::new(198, 51, 100, 2);
    let off_subnet = IpEndpoint::new(remote.into(), PEER_PORT);
    test.iface.set_ipv4_gateway(Some(gateway));
    assert_eq!(test.send(Some(off_subnet), b"sent"), Err(UdpSendError::NeighborPending));
    assert_eq!(test.device.tx, vec![arp_request(gateway)]);
    test.device.tx.clear();
    test.receive(
        arp_frame(
            ArpRepr::EthernetIpv4 {
                operation: ArpOperation::Reply,
                source_hardware_addr: gateway_mac,
                source_protocol_addr: gateway,
                target_hardware_addr: LOCAL_MAC,
                target_protocol_addr: LOCAL,
            },
            gateway_mac,
            LOCAL_MAC,
        ),
        false,
    );
    assert!(test.device.tx.is_empty());
    assert_eq!(
        test.send(Some(off_subnet), b"sent"),
        Ok(())
    );
    assert_eq!(
        test.device.tx,
        vec![send_frame(remote, gateway_mac, b"sent", true)]
    );
    test.device.tx.clear();
    let on_subnet = IpEndpoint::new(REMOTE.into(), PEER_PORT);
    assert_send_error(&mut test, Some(on_subnet), 4, UdpSendError::NeighborPending);
    test.device.tx.clear();
    resolve(&mut test, REMOTE, REMOTE_MAC);
    assert_eq!(
        test.send(Some(on_subnet), b"sent"),
        Ok(())
    );
    assert_eq!(
        test.device.tx,
        vec![send_frame(REMOTE, REMOTE_MAC, b"sent", true)]
    );
}

fn tx_frame(alloc: &crate::phy::TxPool, payload: &[u8]) -> crate::phy::ImmutableFrame {
    let mut frame = crate::phy::alloc_frame(alloc).unwrap();
    frame.as_mut()[..payload.len()].copy_from_slice(payload);
    frame.truncate(payload.len());
    frame.freeze()
}

fn send_tx_frame(
    test: &mut Test,
    to: Option<IpEndpoint>,
    frame: crate::phy::ImmutableFrame,
) -> Result<(), (crate::phy::ImmutableFrame, UdpSendError)> {
    test.iface
        .udp_send_frame(&mut test.device, &mut test.udp, test.handle, to, frame)
}

#[track_caller]
fn assert_frame_sent(result: Result<(), (crate::phy::ImmutableFrame, UdpSendError)>) {
    if let Err((_, error)) = result {
        panic!("frame send failed: {error:?}");
    }
}

/// A shared frame is copied through `udp_send` (its template counts, its bytes), the sent
/// reference is released and the app's clone keeps the payload, unique again.
#[test]
fn udp_shared_frame_copies_and_releases_its_reference() {
    let alloc = crate::phy::TxPool::new(64);
    let mut test = Test::new(1);
    test.udp.source = crate::phy::TxSource::new(alloc.clone());
    resolve(&mut test, REMOTE, REMOTE_MAC);
    let peer = Some(IpEndpoint::new(REMOTE.into(), PEER_PORT));
    let kept = tx_frame(&alloc, b"shared");
    for _ in 0..2 {
        assert_frame_sent(send_tx_frame(&mut test, peer, kept.clone()));
        assert_eq!(alloc.live(), 1);
        assert_eq!(crate::phy::frame_refcount(&kept), 1);
        assert_eq!(kept.as_ref(), b"shared");
    }
    assert_eq!(alloc.releases(), 2);
    let expected = send_frame(REMOTE, REMOTE_MAC, b"shared", true);
    assert_eq!(test.device.tx, vec![expected.clone(), expected]);
    drop(kept);
    assert_eq!(alloc.live(), 0);
}

/// A secondary owned address inside the subnet and one outside it.
const SECOND: Ipv4Address = Ipv4Address::new(192, 168, 1, 9);
const ELSEWHERE: Ipv4Address = Ipv4Address::new(10, 9, 0, 1);

fn udp_config(local_addr: Option<Ipv4Address>) -> UdpConfig {
    UdpConfig {
        port: PORT,
        local_addr,
        rx_queue: 4,
        tx_checksum: true,
        broadcast: false,
    }
}

impl Test {
    /// Receives `datagram(payload, dst)` and returns the payloads now queued on each of
    /// `handles`, draining them.
    fn deliver(&mut self, handles: &[UdpHandle], dst: Ipv4Address, payload: &[u8]) -> Vec<Vec<Vec<u8>>> {
        self.device.rx.push_back(FrameToken {
            frame: RxBuf::counted_frame(datagram(payload, dst, PEER_PORT), 0, self.device.releases.clone()),
            meta: PacketMeta::default(),
        });
        self.iface.poll_ingress_single_udp(Instant::ZERO, &mut self.device, &mut self.tcp, &mut self.udp);
        handles
            .iter()
            .map(|&handle| {
                core::iter::from_fn(|| self.udp.get_mut(handle).recv())
                    .map(|datagram| datagram.payload().to_vec())
                    .collect()
            })
            .collect()
    }
}

/// A datagram to an address goes to the socket bound to it, whichever socket was added first;
/// one to an address without a bound socket (the interface's own, or another owned one) goes to
/// the port's all-IP socket.
#[test]
fn bound_socket_beats_all_ip_in_either_creation_order() {
    let got = |payload: &[u8]| vec![payload.to_vec()];
    for bound_first in [true, false] {
        let configs = if bound_first {
            [udp_config(Some(SECOND)), udp_config(None)]
        } else {
            [udp_config(None), udp_config(Some(SECOND))]
        };
        let (mut test, handles) = Test::bound(&[SECOND, ELSEWHERE], &configs, 0);
        let [bound, all] = if bound_first { [handles[0], handles[1]] } else { [handles[1], handles[0]] };
        assert_eq!(test.deliver(&[bound, all], SECOND, b"second"), [got(b"second"), vec![]]);
        assert_eq!(test.deliver(&[bound, all], LOCAL, b"local"), [vec![], got(b"local")]);
        assert_eq!(test.deliver(&[bound, all], ELSEWHERE, b"other"), [vec![], got(b"other")]);
    }
}

