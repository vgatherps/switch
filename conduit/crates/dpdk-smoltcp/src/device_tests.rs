use super::*;
use crate::eal::with_test_eal;
use crate::port::tests::{
    assert_no_pools, enable_rx_checksum, enable_rx_timestamp, enable_tx_tcp_checksum,
    enable_tx_udp_checksum, in_use, peer_receive, prepare_args, prepare_calls, prepare_packets,
    produce, rx_frame_bytes, tx_calls, FaultGuard, Faults, Fixture,
};
use switch_test_kit::pair::{self, Side};
use smoltcp::iface::{Config, Interface, PollIngressSingleResult, TcpSet};
use smoltcp::phy::{
    ChecksumCapabilities, Device as _, PacketMeta, RxToken as _, TxChecksum, TxToken as _,
};
use switch_buffer::PoolConfig;
use smoltcp::wire::{
    EthernetAddress, EthernetFrame, EthernetProtocol, EthernetRepr, HardwareAddress, IpAddress,
    IpCidr, IpProtocol, Ipv4Address, Ipv4Packet, Ipv4Repr, TcpControl, TcpPacket, TcpRepr,
    TcpSeqNumber, UdpPacket, UdpRepr,
};
use std::panic::{catch_unwind, AssertUnwindSafe};
use switch_dpdk_sys::{
    RTE_MBUF_F_RX_IP_CKSUM_BAD, RTE_MBUF_F_RX_IP_CKSUM_GOOD,
    RTE_MBUF_F_RX_L4_CKSUM_BAD, RTE_MBUF_F_RX_L4_CKSUM_GOOD,
};

const NOW: Instant = Instant::ZERO;
const FRAME: usize = 1514;

fn ones_complement_sum(bytes: &[u8]) -> u16 {
    let mut sum = 0u32;
    let mut words = bytes.chunks_exact(2);
    for word in &mut words {
        sum = sum
            .checked_add(u32::from(u16::from_be_bytes([word[0], word[1]])))
            .expect("TCP checksum sum fits u32");
    }
    if let Some(&last) = words.remainder().first() {
        sum = sum
            .checked_add(u32::from(last) << 8)
            .expect("TCP checksum sum fits u32");
    }
    while sum > u32::from(u16::MAX) {
        sum = (sum & 0xffff)
            .checked_add(sum >> 16)
            .expect("TCP checksum fold fits u32");
    }
    u16::try_from(sum).expect("TCP checksum sum is folded")
}

fn open(eal: &crate::Eal, rx_staging: usize, tx_pending: usize) -> (Fixture, Device) {
    let fixture = Fixture::new();
    let port = unsafe { Port::open(eal, fixture.config()) }.unwrap();
    (fixture, Device::new(port, rx_staging, tx_pending))
}

/// The fixture's config with its RX pool at `rx_reserve` for a Stack staging `rx_staging`,
/// the smallest RX pool `Stack::new` accepts.
fn stack_port_config(fixture: &Fixture, rx_staging: usize) -> crate::port::PortConfig<'static> {
    let mut config = fixture.config();
    let reserve = crate::rx_reserve(config.rx_descriptors, config.rx_burst, rx_staging, config.rx_pool.cache_size);
    config.rx_pool.count = u32::try_from(reserve).unwrap();
    config
}

/// Peer drains the TX ring; every buffer must be back before close. Every
/// frame-pool object then allocates once and only once, so a double free
/// (an object queued twice) fails here.
fn finish(fixture: Fixture, device: Device) {
    let port = device.into_port();
    drop(peer_receive(&fixture, 16));
    assert_eq!(in_use(&port), (0, 0));
    assert_frames_returned_exactly_once(&port);
    port.try_close().unwrap();
    fixture.close().unwrap();
}

fn assert_frames_returned_exactly_once(port: &Port) {
    let pool = port.frame_pool();
    assert_eq!(pool.in_use_count(), 0);
    let source = port.frame_source();
    let all: Vec<_> = std::iter::from_fn(|| source.alloc().map(|f| f.freeze())).collect();
    let mut owners: Vec<_> = all.iter().map(|frame| unsafe { phy::frame_mbuf(frame) }).collect();
    owners.sort();
    owners.dedup();
    assert_eq!((all.len(), owners.len()), (pool.count(), pool.count()));
    drop(all);
    assert_eq!(pool.in_use_count(), 0);
}

fn stage(fixture: &Fixture, device: &mut Device, bytes: &[u8]) {
    produce(fixture, &[rx_frame_bytes(&device.port, bytes)]);
    let staged = device.rx.len();
    assert_eq!(
        device.rx_burst().unwrap(),
        RxBurst {
            accepted: 1,
            rejected: 0,
        }
    );
    assert_eq!(device.rx.len(), staged + 1);
}

fn pending(device: &Device) -> Vec<Vec<u8>> {
    device.tx.iter().map(|p| p.data().to_vec()).collect()
}

fn send(device: &mut Device, bytes: &[u8]) {
    device
        .transmit(NOW)
        .unwrap()
        .consume(bytes.len(), |buf| buf.copy_from_slice(bytes));
}

const TCP_OFFLOAD: Option<TxChecksum> = Some(TxChecksum::Tcp {
    ip_header_len: 24,
    tcp_header_len: 32,
});

fn send_meta(device: &mut Device, bytes: &[u8], tx_checksum: Option<TxChecksum>) {
    let mut token = device.transmit(NOW).unwrap();
    let mut meta = PacketMeta::default();
    meta.tx_checksum = tx_checksum;
    token.set_meta(meta);
    token.consume(bytes.len(), |buf| buf.copy_from_slice(bytes));
}

fn checksum_syn() -> Vec<u8> {
    let caps = ChecksumCapabilities::default();
    let src = Ipv4Address::new(10, 0, 0, 2);
    let dst = Ipv4Address::new(10, 0, 0, 1);
    let eth = EthernetRepr {
        src_addr: EthernetAddress([0x02, 0, 0, 0, 0, 2]),
        dst_addr: EthernetAddress([0x02, 0, 0, 0, 0, 1]),
        ethertype: EthernetProtocol::Ipv4,
    };
    let tcp = TcpRepr {
        src_port: 49152,
        dst_port: 80,
        control: TcpControl::Syn,
        seq_number: TcpSeqNumber(1),
        ack_number: None,
        window_len: 65535,
        window_scale: None,
        max_seg_size: None,
        sack_permitted: false,
        sack_ranges: [None; 3],
        timestamp: None,
        payload: &[],
    };
    let ip = Ipv4Repr {
        src_addr: src,
        dst_addr: dst,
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
        &IpAddress::Ipv4(src),
        &IpAddress::Ipv4(dst),
        &caps,
    );
    bytes
}

fn stage_checksum(fixture: &Fixture, device: &mut Device, bytes: &[u8], flags: u64) {
    let raw = rx_frame_bytes(&device.port, bytes);
    // SAFETY: the producer exclusively owns this live RX-pool mbuf.
    unsafe { (*raw).ol_flags = flags };
    produce(fixture, &[raw]);
    assert_eq!(
        device.rx_burst().unwrap(),
        RxBurst {
            accepted: 1,
            rejected: 0,
        }
    );
}

fn checksum_meta(fixture: &Fixture, device: &mut Device, flags: u64, verified: (bool, bool)) {
    let bytes = checksum_syn();
    stage_checksum(fixture, device, &bytes, flags);
    let rx = device.receive(NOW).unwrap();
    let mut expected = PacketMeta::default();
    expected.ipv4_checksum_verified = verified.0;
    expected.l4_checksum_verified = verified.1;
    assert_eq!(rx.meta(), expected);
    assert_eq!(rx.into_buf().as_slice(), bytes);
    assert_eq!(in_use(&device.port), (0, 0));
}

fn checksum_ingress(fixture: &Fixture, device: &mut Device, bytes: &[u8], flags: u64, reply: bool) {
    let mut iface = Interface::new(
        Config::new(HardwareAddress::Ethernet(EthernetAddress([
            0x02, 0, 0, 0, 0, 1,
        ]))),
        device,
        NOW,
    );
    iface.update_ip_addrs(|addrs| {
        addrs
            .push(IpCidr::new(Ipv4Address::new(10, 0, 0, 1).into(), 24))
            .unwrap();
    });
    let mut sockets = TcpSet::new(64);
    let mut arp = Vec::new();
    arp.extend_from_slice(&[0x02, 0, 0, 0, 0, 1]);
    arp.extend_from_slice(&[0x02, 0, 0, 0, 0, 2]);
    arp.extend_from_slice(&[0x08, 0x06, 0, 1, 0x08, 0x00, 6, 4, 0, 2]);
    arp.extend_from_slice(&[0x02, 0, 0, 0, 0, 2]);
    arp.extend_from_slice(&[10, 0, 0, 2]);
    arp.extend_from_slice(&[0x02, 0, 0, 0, 0, 1]);
    arp.extend_from_slice(&[10, 0, 0, 1]);
    stage(fixture, device, &arp);
    iface.poll_ingress_single(NOW, device, &mut sockets);
    assert!(device.tx.is_empty());
    stage_checksum(fixture, device, bytes, flags);
    assert_ne!(
        iface.poll_ingress_single(NOW, device, &mut sockets),
        PollIngressSingleResult::None
    );
    assert!(device.rx.is_empty());
    assert_eq!(device.tx.len(), usize::from(reply));
    assert_eq!(in_use(&device.port).0, 0);
    if reply {
        let frame = EthernetFrame::new_checked(device.tx.front().unwrap().data()).unwrap();
        assert_eq!(frame.ethertype(), EthernetProtocol::Ipv4);
        let ip = Ipv4Packet::new_checked(frame.payload()).unwrap();
        assert!(ip.verify_checksum());
        let tcp = TcpPacket::new_checked(ip.payload()).unwrap();
        let repr = TcpRepr::parse(
            &tcp,
            &IpAddress::Ipv4(ip.src_addr()),
            &IpAddress::Ipv4(ip.dst_addr()),
            &ChecksumCapabilities::default(),
        )
        .unwrap();
        assert_eq!(repr.control, TcpControl::Rst);
        assert_eq!((repr.src_port, repr.dst_port), (80, 49152));
        assert_eq!(repr.ack_number, Some(TcpSeqNumber(2)));
        assert_eq!(device.flush().unwrap(), 1);
        drop(peer_receive(fixture, 16));
    }
}

#[switch_test_support::pinned_test]
fn good_skips_verify() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 4);
        enable_rx_checksum(&mut device.port);
        let good = RTE_MBUF_F_RX_IP_CKSUM_GOOD | RTE_MBUF_F_RX_L4_CKSUM_GOOD;
        checksum_meta(&fixture, &mut device, good, (true, true));
        let mut bytes = checksum_syn();
        // Ethernet (14), IPv4 (20), TCP checksum offset (16).
        bytes[14 + 20 + 16] ^= 1;
        checksum_ingress(&fixture, &mut device, &bytes, good, true);
        // Prove IPv4 GOOD independently skips the header check too.
        bytes[14 + 10] ^= 1;
        checksum_ingress(&fixture, &mut device, &bytes, good, true);
        finish(fixture, device);
    });
}

#[switch_test_support::pinned_test]
fn unknown_still_verified() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 4);
        enable_rx_checksum(&mut device.port);
        checksum_meta(&fixture, &mut device, 0, (false, false));
        checksum_meta(
            &fixture,
            &mut device,
            RTE_MBUF_F_RX_IP_CKSUM_GOOD,
            (true, false),
        );
        checksum_meta(
            &fixture,
            &mut device,
            RTE_MBUF_F_RX_L4_CKSUM_GOOD,
            (false, true),
        );
        let mut tcp_bad = checksum_syn();
        tcp_bad[14 + 20 + 16] ^= 1;
        checksum_ingress(&fixture, &mut device, &tcp_bad, 0, false);
        checksum_ingress(
            &fixture,
            &mut device,
            &tcp_bad,
            RTE_MBUF_F_RX_IP_CKSUM_GOOD,
            false,
        );
        let mut ip_bad = checksum_syn();
        ip_bad[14 + 10] ^= 1;
        checksum_ingress(&fixture, &mut device, &ip_bad, 0, false);
        checksum_ingress(
            &fixture,
            &mut device,
            &ip_bad,
            RTE_MBUF_F_RX_L4_CKSUM_GOOD,
            false,
        );
        checksum_ingress(&fixture, &mut device, &checksum_syn(), 0, true);
        finish(fixture, device);
    });
}

#[switch_test_support::pinned_test]
fn bad_l4_meta_is_not_verified() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 4);
        enable_rx_checksum(&mut device.port);
        for (flags, verified) in [
            (RTE_MBUF_F_RX_L4_CKSUM_BAD, (false, false)),
            (RTE_MBUF_F_RX_IP_CKSUM_GOOD | RTE_MBUF_F_RX_L4_CKSUM_BAD, (true, false)),
        ] {
            checksum_meta(&fixture, &mut device, flags, verified);
        }
        finish(fixture, device);
    });
}

#[switch_test_support::pinned_test]
fn profile_off_ignores_verdicts() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 4);
        let bad = RTE_MBUF_F_RX_IP_CKSUM_BAD | RTE_MBUF_F_RX_L4_CKSUM_BAD;
        let good = RTE_MBUF_F_RX_IP_CKSUM_GOOD | RTE_MBUF_F_RX_L4_CKSUM_GOOD;
        checksum_meta(&fixture, &mut device, bad, (false, false));
        checksum_meta(&fixture, &mut device, good, (false, false));
        checksum_ingress(&fixture, &mut device, &checksum_syn(), bad, true);
        let mut bytes = checksum_syn();
        bytes[14 + 20 + 16] ^= 1;
        checksum_ingress(&fixture, &mut device, &bytes, good, false);
        enable_rx_checksum(&mut device.port);
        checksum_meta(&fixture, &mut device, good, (true, true));
        finish(fixture, device);
    });
}

fn tcp_frame() -> Vec<u8> {
    let mut frame = vec![0; 14 + 24 + 32 + 4];
    frame[12..14].copy_from_slice(&[0x08, 0x00]);
    frame[14] = 0x46;
    frame[16..18].copy_from_slice(&60u16.to_be_bytes());
    frame[22] = 64;
    frame[23] = 6;
    frame[26..30].copy_from_slice(&[192, 0, 2, 1]);
    frame[30..34].copy_from_slice(&[192, 0, 2, 2]);
    frame[38..40].copy_from_slice(&49152u16.to_be_bytes());
    frame[40..42].copy_from_slice(&80u16.to_be_bytes());
    frame[50] = 0x80;
    frame[51] = 0x10;
    frame[58..70].fill(1);
    frame[70..].copy_from_slice(b"data");
    Ipv4Packet::new_unchecked(&mut frame[14..]).fill_checksum();
    frame
}

fn tx_metadata(packet: &TxPacket) -> (u64, u64, u64, u64) {
    mbuf_tx_metadata(packet.as_ptr())
}

fn mbuf_tx_metadata(mbuf: *mut switch_dpdk_sys::rte_mbuf) -> (u64, u64, u64, u64) {
    unsafe {
        let raw = &*mbuf;
        let lengths = &raw.__bindgen_anon_3.__bindgen_anon_1;
        (
            raw.ol_flags(),
            lengths.l2_len(),
            lengths.l3_len(),
            lengths.l4_len(),
        )
    }
}

fn udp_frame() -> Vec<u8> {
    let caps = ChecksumCapabilities::default();
    let udp = UdpRepr {
        src_port: 49152,
        dst_port: 80,
    };
    let ip = Ipv4Repr {
        src_addr: Side::A.ip(),
        dst_addr: Side::B.ip(),
        next_header: IpProtocol::Udp,
        payload_len: udp.header_len() + 4,
        hop_limit: 64,
    };
    let mut bytes = vec![0; 14 + ip.buffer_len() + ip.payload_len];
    let mut eth = EthernetFrame::new_unchecked(&mut bytes);
    EthernetRepr {
        src_addr: Side::A.mac(),
        dst_addr: Side::B.mac(),
        ethertype: EthernetProtocol::Ipv4,
    }
    .emit(&mut eth);
    let mut packet = Ipv4Packet::new_unchecked(eth.payload_mut());
    ip.emit(&mut packet, &caps);
    udp.emit(
        &mut UdpPacket::new_unchecked(packet.payload_mut()),
        &ip.src_addr.into(),
        &ip.dst_addr.into(),
        4,
        |out| out.copy_from_slice(b"data"),
        &caps,
    );
    assert_eq!(packet.header_len(), 20);
    assert_eq!(UdpPacket::new_checked(packet.payload_mut()).unwrap().len(), 12);
    bytes
}

#[switch_test_support::pinned_test]
fn tx_metadata_and_one_prepare_for_mixed_frames() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 8);
        enable_tx_tcp_checksum(&mut device.port);
        enable_tx_udp_checksum(&mut device.port);
        let calls = prepare_calls();
        let recorded = prepare_packets().len();
        let tcp = tcp_frame();
        let udp = udp_frame();
        let mut options = udp[..34].to_vec();
        options.extend_from_slice(&[1; 4]);
        options.extend_from_slice(&udp[34..]);
        options[14] = 0x46;
        let total = u16::from_be_bytes([udp[16], udp[17]]) + 4;
        options[16..18].copy_from_slice(&total.to_be_bytes());
        Ipv4Packet::new_unchecked(&mut options[14..]).fill_checksum();
        let mut arp = vec![0; 42];
        arp[12..14].copy_from_slice(&[0x08, 0x06]);
        let mut icmp = udp.clone();
        icmp[23] = 1;
        send_meta(&mut device, &tcp, TCP_OFFLOAD);
        send_meta(&mut device, &udp, Some(TxChecksum::Udp { ip_header_len: 20 }));
        send_meta(&mut device, &options, Some(TxChecksum::Udp { ip_header_len: 24 }));
        send(&mut device, &arp);
        send(&mut device, &icmp);
        let metadata = [
            (RTE_MBUF_F_TX_IPV4 | RTE_MBUF_F_TX_TCP_CKSUM, 14, 24, 32),
            (RTE_MBUF_F_TX_IPV4 | RTE_MBUF_F_TX_UDP_CKSUM, 14, 20, 8),
            (RTE_MBUF_F_TX_IPV4 | RTE_MBUF_F_TX_UDP_CKSUM, 14, 24, 8),
            (0, 0, 0, 0),
            (0, 0, 0, 0),
        ];
        for (packet, expected) in device.tx.iter().zip(metadata) {
            assert_eq!(tx_metadata(packet), expected);
        }
        let ids: Vec<_> = device.tx.iter().map(|packet| packet.as_ptr() as usize).collect();
        let mut faults = Faults::default();
        faults.tx_accept_limit = Some(0);
        let guard = FaultGuard::new(faults);
        assert_eq!(device.flush(), Ok(0));
        assert_eq!(prepare_calls(), calls + 1);
        assert_eq!(prepare_args(), (device.port.port_id(), 0, 5));
        assert_eq!(&prepare_packets()[recorded..], &[ids]);
        assert_eq!(pending(&device), [tcp, udp, options, arp, icmp]);
        assert_eq!(device.flush(), Ok(0));
        assert_eq!(prepare_calls(), calls + 1);
        drop(guard);
        finish(fixture, device);
    });
}

#[switch_test_support::pinned_test]
fn tx_profile_off_leaves_complete_frames_untouched() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 4);
        let frame = tcp_frame();
        let calls = prepare_calls();
        send(&mut device, &frame);
        assert_eq!(tx_metadata(&device.tx[0]), (0, 0, 0, 0));
        let mut faults = Faults::default();
        faults.tx_accept_limit = Some(0);
        let guard = FaultGuard::new(faults);
        assert_eq!(device.flush(), Ok(0));
        assert_eq!(tx_metadata(&device.tx[0]), (0, 0, 0, 0));
        assert_eq!(device.tx[0].data(), frame);
        assert_eq!(prepare_calls(), calls);
        drop(guard);
        finish(fixture, device);
    });
}

#[switch_test_support::pinned_test]
fn flush_prepares_once_across_partial_bursts() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 4);
        enable_tx_tcp_checksum(&mut device.port);
        let frames: Vec<_> = (1..=5u8)
            .map(|value| {
                let mut frame = tcp_frame();
                frame[70] = value;
                frame
            })
            .collect();
        for frame in &frames[..3] {
            send_meta(&mut device, frame, TCP_OFFLOAD);
        }
        let mut faults = Faults::default();
        faults.tx_accept_limit = Some(1);
        let guard = FaultGuard::new(faults);
        let calls = prepare_calls();
        let recorded = prepare_packets().len();
        let initial_ids: Vec<_> = device.tx.iter().map(|packet| packet.as_ptr() as usize).collect();
        let bursts = tx_calls();
        let metadata = (RTE_MBUF_F_TX_IPV4 | RTE_MBUF_F_TX_TCP_CKSUM, 14, 24, 32);
        assert_eq!(device.flush(), Ok(1));
        assert_eq!(device.pending(), 2);
        assert_eq!(prepare_calls(), calls + 1);
        assert_eq!(&prepare_packets()[recorded..], &[initial_ids]);
        assert_eq!(tx_calls(), bursts + 1);
        assert_eq!(pending(&device).as_slice(), &frames[1..3]);
        send_meta(&mut device, &frames[3], TCP_OFFLOAD);
        let new_id = device.tx.back().unwrap().as_ptr() as usize;
        assert_eq!(tx_metadata(&device.tx[0]), metadata);
        assert_eq!(tx_metadata(&device.tx[1]), metadata);
        assert_eq!(tx_metadata(&device.tx[2]), metadata);
        assert_eq!(device.flush(), Ok(1));
        assert_eq!(device.pending(), 2);
        assert_eq!(prepare_calls(), calls + 2);
        assert_eq!(&prepare_packets()[recorded + 1..], &[vec![new_id]]);
        assert_eq!(tx_calls(), bursts + 2);
        assert_eq!(pending(&device).as_slice(), &frames[2..4]);
        assert_eq!(tx_metadata(&device.tx[0]), metadata);
        assert_eq!(tx_metadata(&device.tx[1]), metadata);
        drop(guard);
        assert_eq!(device.flush(), Ok(2));
        assert_eq!(prepare_calls(), calls + 2);
        assert_eq!(&prepare_packets()[recorded + 1..], &[vec![new_id]]);
        assert_eq!(tx_calls(), bursts + 3);
        assert!(device.tx.is_empty());
        send_meta(&mut device, &frames[4], TCP_OFFLOAD);
        let last_id = device.tx.back().unwrap().as_ptr() as usize;
        assert_eq!(tx_metadata(&device.tx[0]), metadata);
        faults.tx_accept_limit = Some(0);
        let guard = FaultGuard::new(faults);
        assert_eq!(device.flush(), Ok(0));
        assert_eq!(device.pending(), 1);
        assert_eq!(prepare_calls(), calls + 3);
        assert_eq!(&prepare_packets()[recorded + 2..], &[vec![last_id]]);
        assert_eq!(tx_calls(), bursts + 4);
        assert_eq!(tx_metadata(&device.tx[0]), metadata);
        drop(guard);
        finish(fixture, device);
    });
}

#[switch_test_support::pinned_test]
fn udp_send_offload_writes_zero_and_flags_frame() {
    use smoltcp::iface::{UdpConfig, UdpSet};
    use smoltcp::wire::{ArpOperation, ArpPacket, ArpRepr, IpEndpoint};

    with_test_eal(|eal| {
        for (offload, tx_checksum) in [(true, true), (true, false), (false, true)] {
            let (fixture, mut device) = open(eal, 4, 4);
            if offload {
                enable_tx_udp_checksum(&mut device.port);
            }
            let mut config = Config::new(Side::A.mac().into());
            config.random_seed = 1;
            let mut iface = Interface::new(config, &mut device, NOW);
            iface.update_ip_addrs(|addrs| {
                addrs.push(IpCidr::new(Side::A.ip().into(), 24)).unwrap();
            });
            let arp = ArpRepr::EthernetIpv4 {
                operation: ArpOperation::Reply,
                source_hardware_addr: Side::B.mac(),
                source_protocol_addr: Side::B.ip(),
                target_hardware_addr: Side::A.mac(),
                target_protocol_addr: Side::A.ip(),
            };
            let mut bytes = vec![0; 14 + arp.buffer_len()];
            let mut eth = EthernetFrame::new_unchecked(&mut bytes);
            eth.set_src_addr(Side::B.mac());
            eth.set_dst_addr(Side::A.mac());
            eth.set_ethertype(EthernetProtocol::Arp);
            arp.emit(&mut ArpPacket::new_unchecked(eth.payload_mut()));
            stage(&fixture, &mut device, &bytes);
            let mut tcp = TcpSet::new(64);
            iface.poll_ingress_single(NOW, &mut device, &mut tcp);
            assert!(device.tx.is_empty());
            let mut udp = UdpSet::new(1, device.frame_source());
            let handle = udp
                .add(&iface, UdpConfig {
                    port: 49152,
                    local_addr: None,
                    rx_queue: 1,
                    tx_checksum,
                    broadcast: false,
                })
                .unwrap();
            let payload = b"datagram";
            let to = Some(IpEndpoint::new(Side::B.ip().into(), 80));
            assert_eq!(iface.udp_send(&mut device, &mut udp, handle, to, payload), Ok(()));
            let expected = if offload {
                (RTE_MBUF_F_TX_IPV4 | RTE_MBUF_F_TX_UDP_CKSUM, 14, 20, 8)
            } else {
                (0, 0, 0, 0)
            };
            assert_eq!(device.pending(), 1);
            let ip = Ipv4Packet::new_checked(&device.tx[0].data()[14..]).unwrap();
            assert!(ip.verify_checksum());
            let packet = UdpPacket::new_checked(ip.payload()).unwrap();
            assert_eq!(packet.payload(), payload);
            if offload {
                assert_eq!(packet.checksum(), 0);
            } else {
                assert_ne!(packet.checksum(), 0);
                assert!(packet.verify_checksum(&ip.src_addr().into(), &ip.dst_addr().into()));
            }
            assert_eq!(tx_metadata(&device.tx[0]), expected);
            let calls = prepare_calls();
            let mut faults = Faults::default();
            faults.tx_accept_limit = Some(0);
            let guard = FaultGuard::new(faults);
            assert_eq!(device.flush(), Ok(0));
            assert_eq!(tx_metadata(&device.tx[0]), expected);
            assert_eq!(prepare_calls(), calls + u32::from(offload));
            if offload {
                assert_eq!(prepare_args(), (device.port.port_id(), 0, 1));
                let raw = device.tx[0].as_ptr();
                assert_eq!(
                    unsafe { switch_dpdk_sys::dpdk_raw_net_intel_cksum_prepare(raw) },
                    0
                );
                // SAFETY: the pending packet is this TX-pool mbuf's only reference.
                let len = usize::from(unsafe { (*raw).data_len() });
                let bytes = unsafe { std::slice::from_raw_parts_mut((*raw).data_ptr(), len) };
                let mut ip = Ipv4Packet::new_checked(&mut bytes[14..]).unwrap();
                let completed = !ones_complement_sum(ip.payload_mut());
                UdpPacket::new_checked(ip.payload_mut()).unwrap().set_checksum(completed);
            }
            let ip = Ipv4Packet::new_checked(&device.tx[0].data()[14..]).unwrap();
            assert!(ip.verify_checksum());
            let packet = UdpPacket::new_checked(ip.payload()).unwrap();
            assert_ne!(packet.checksum(), 0);
            assert!(packet.verify_checksum(&ip.src_addr().into(), &ip.dst_addr().into()));
            assert_eq!(packet.payload(), payload);
            drop(guard);
            assert_eq!(device.flush(), Ok(1));
            assert_eq!(prepare_calls(), calls + u32::from(offload));
            finish(fixture, device);
        }
    });
}

#[switch_test_support::pinned_test]
fn hardware_stamp_reaches_rx_buf() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 4);
        enable_rx_timestamp(&mut device.port);
        let field = device.port.rx_timestamp_field().unwrap();
        check_rx_timestamp(&fixture, &mut device, field, true, 0xfedc_ba98_7654_3210);
        finish(fixture, device);
        assert_no_pools();
    });
}

fn write_rx_timestamp(
    raw: *mut switch_dpdk_sys::rte_mbuf,
    field: crate::port::RxTimestampField,
    stamp: u64,
    flagged: bool,
) {
    // SAFETY: the test producer exclusively owns this live RX-pool mbuf. The
    // production registration supplied a field within it with u64 alignment.
    unsafe {
        raw.cast::<u8>().add(field.offset).cast::<u64>().write(stamp);
        (*raw).ol_flags = if flagged { field.flag } else { 0 };
    }
}

fn check_rx_timestamp(
    fixture: &Fixture,
    device: &mut Device,
    field: crate::port::RxTimestampField,
    flagged: bool,
    expected: u64,
) {
    let bytes = b"hardware stamp";
    let raw = rx_frame_bytes(&device.port, bytes);
    write_rx_timestamp(raw, field, 0xfedc_ba98_7654_3210, flagged);
    produce(fixture, &[raw]);
    assert_eq!(device.rx_burst().unwrap().accepted, 1);
    let frame = device.receive(NOW).unwrap().into_buf();
    assert_eq!(frame.rx_timestamp(), expected);
    assert_eq!(frame.as_slice(), bytes);
    assert_eq!(in_use(&device.port).0, 1);
    drop(frame);
    assert_eq!(in_use(&device.port).0, 0);
}

#[switch_test_support::pinned_test]
fn udp_datagram_reports_hardware_stamp() {
    use crate::{Stack, StackConfig, UdpConfig, DEFAULT_NEIGHBOR_CAPACITY};
    use smoltcp::wire::Ipv4Cidr;

    with_test_eal(|eal| {
        let fixture = Fixture::new();
        // SAFETY: the fixture owns this newly created ethdev and its rings on
        // the EAL owner thread; Port::open preserves the production pool contract.
        let mut port = unsafe { Port::open(eal, stack_port_config(&fixture, 8)) }.unwrap();
        enable_rx_timestamp(&mut port);
        let field = port.rx_timestamp_field().unwrap();
        let stamps = [0x1234_5678_9abc_def0, 0xfedc_ba98_7654_3210];
        let bytes = udp_frame();
        let packets = stamps.map(|stamp| {
            let raw = rx_frame_bytes(&port, &bytes);
            write_rx_timestamp(raw, field, stamp, true);
            raw
        });
        produce(&fixture, &packets);
        let config = StackConfig {
            ethernet: Side::B.mac(),
            ipv4: Ipv4Cidr::new(Side::B.ip(), 24),
            gateway: None,
            paths: &[],
            owned_ipv4: &[],
            random_seed: 1,
            neighbor_capacity: DEFAULT_NEIGHBOR_CAPACITY,
            max_sockets: 2,
            max_udp_sockets: 1,
            rx_staging: 8,
            tx_pending: 8,
        };
        let mut stack = match Stack::new(port, config, NOW) {
            Ok(stack) => stack,
            Err((_, error)) => panic!("{error}"),
        };
        let handle = stack
            .add_udp(UdpConfig {
                port: 80,
                local_addr: None,
                rx_queue: 2,
                tx_checksum: true,
                broadcast: false,
            })
            .unwrap();
        let turn = stack.turn(NOW, 8).unwrap();
        assert_eq!((turn.rx_received, turn.rx_processed), (2, 2));
        let first = stack.udp_mut(&handle).recv().unwrap();
        let second = stack.udp_mut(&handle).recv().unwrap();
        assert_eq!(first.payload(), b"data");
        assert_eq!(second.payload(), b"data");
        assert_eq!(first.rx_timestamp(), stamps[0]);
        assert_eq!(second.rx_timestamp(), stamps[1]);
        assert_eq!(stack.udp(&handle).rx_queued(), 0);
        drop((first, second));
        let port = stack.into_port();
        assert!(peer_receive(&fixture, 16).is_empty());
        assert_eq!(in_use(&port), (0, 0));
        port.try_close().unwrap();
        fixture.close().unwrap();
        assert_no_pools();
    });
}

fn check_tcp_rx_timestamps(eal: &crate::Eal, payloads: [&[u8]; 2]) {
    use crate::{Stack, StackConfig, DEFAULT_NEIGHBOR_CAPACITY};
    use smoltcp::socket::tcp::State;
    use smoltcp::wire::{ArpOperation, Ipv4Cidr};

    let fixture = Fixture::new();
    let port = unsafe { Port::open(eal, stack_port_config(&fixture, 8)) }.unwrap();
    let mut device = Device::new(port, 8, 8);
    enable_rx_timestamp(&mut device.port);
    let field = device.port.rx_timestamp_field().unwrap();
    let stamps = [0x1234_5678_9abc_def0, 0xfedc_ba98_7654_3210];
    let mut reply = TcpRepr {
        src_port: 80,
        dst_port: 49152,
        control: TcpControl::Syn,
        seq_number: TcpSeqNumber(100),
        ack_number: Some(TcpSeqNumber(0)),
        window_len: 4096,
        window_scale: None,
        max_seg_size: Some(512),
        sack_permitted: false,
        sack_ranges: [None; 3],
        timestamp: None,
        payload: &[],
    };
    // Retain real RX-pool packets while the handshake supplies our sequence number.
    stage(&fixture, &mut device, &pair::tcp_frame(Side::B, &reply));
    let mut syn_ack = device.rx.pop_front().unwrap();
    let mut packets = Vec::new();
    reply.control = TcpControl::None;
    reply.max_seg_size = None;
    reply.seq_number = TcpSeqNumber(101);
    for payload in payloads {
        reply.payload = payload;
        stage(&fixture, &mut device, &pair::tcp_frame(Side::B, &reply));
        packets.push(device.rx.pop_front().unwrap());
        reply.seq_number += payload.len();
    }
    let arp = switch_test_kit::ring_port::arp(
        ArpOperation::Reply,
        Side::A.mac(),
        (Side::B.mac(), Side::B.ip()),
        (Side::A.mac(), Side::A.ip()),
    );
    produce(&fixture, &[rx_frame_bytes(&device.port, &arp)]);
    let config = StackConfig {
        ethernet: Side::A.mac(),
        ipv4: Ipv4Cidr::new(Side::A.ip(), 24),
        gateway: None,
        paths: &[],
        owned_ipv4: &[],
        random_seed: 1,
        neighbor_capacity: DEFAULT_NEIGHBOR_CAPACITY,
        max_sockets: 1,
        max_udp_sockets: 0,
        rx_staging: 8,
        tx_pending: 8,
    };
    let mut stack = match Stack::new(device.into_port(), config, NOW) {
        Ok(stack) => stack,
        Err((_, error)) => panic!("{error}"),
    };
    let handle = stack.add_tcp(pair::tcp_socket_sized(4096)).unwrap();
    stack.tcp_mut(&handle).set_ack_delay(None);
    stack.connect(&handle, (Side::B.ip(), 80), 49152).unwrap();
    stack.turn(NOW, 8).unwrap();
    let sent = peer_receive(&fixture, 16);
    assert_eq!(sent.len(), 1);
    let syn = pair::segment(sent[0].data(), Side::A);
    assert_eq!(syn.control, TcpControl::Syn);
    let local_seq = syn.seq_number + 1;
    drop(sent);
    reply.control = TcpControl::Syn;
    reply.seq_number = TcpSeqNumber(100);
    reply.ack_number = Some(local_seq);
    reply.max_seg_size = Some(512);
    reply.payload = &[];
    syn_ack
        .data_mut()
        .copy_from_slice(&pair::tcp_frame(Side::B, &reply));
    let raw = syn_ack.as_ptr();
    // The fixture ring takes ownership; Stack returns this mbuf after processing it.
    std::mem::forget(syn_ack);
    produce(&fixture, &[raw]);
    stack.turn(NOW, 8).unwrap();
    assert_eq!(stack.tcp(&handle).state(), State::Established);
    drop(peer_receive(&fixture, 16));
    reply.control = TcpControl::None;
    reply.max_seg_size = None;
    reply.seq_number = TcpSeqNumber(101);
    for ((mut packet, payload), stamp) in packets.into_iter().zip(payloads).zip(stamps) {
        reply.payload = payload;
        packet
            .data_mut()
            .copy_from_slice(&pair::tcp_frame(Side::B, &reply));
        let raw = packet.as_ptr();
        write_rx_timestamp(raw, field, stamp, true);
        std::mem::forget(packet);
        produce(&fixture, &[raw]);
        let turn = stack.turn(NOW, 8).unwrap();
        assert_eq!((turn.rx_received, turn.rx_processed), (1, 1));
        drop(peer_receive(&fixture, 16));
        reply.seq_number += payload.len();
    }
    for (payload, stamp) in payloads.into_iter().zip(stamps) {
        let frame = stack.tcp_mut(&handle).recv().unwrap().unwrap();
        assert_eq!(frame.payload(), payload);
        assert_eq!(frame.rx_timestamp(), stamp);
    }
    assert!(stack.tcp_mut(&handle).recv().unwrap().is_none());
    assert_eq!(stack.tcp(&handle).recv_queue(), 0);
    let port = stack.into_port();
    assert!(peer_receive(&fixture, 16).is_empty());
    assert_eq!(in_use(&port), (0, 0));
    port.try_close().unwrap();
    fixture.close().unwrap();
    assert_no_pools();
}

#[switch_test_support::pinned_test]
fn tcp_views_carry_hardware_stamps() {
    with_test_eal(|eal| {
        check_tcp_rx_timestamps(eal, [&[b'a'; 200], &[b'b'; 200]]);
    });
}

#[switch_test_support::pinned_test]
fn rx_into_buf_releases_on_drop_without_copy() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 4);
        stage(&fixture, &mut device, b"owned rx bytes");
        let data = device.rx.front().unwrap().data().as_ptr();
        let frame = device.receive(NOW).unwrap().into_buf();
        assert_eq!(frame.as_slice().as_ptr(), data);
        assert_eq!(frame.as_slice(), b"owned rx bytes");
        assert_eq!(in_use(&device.port), (1, 0));
        drop(frame);
        assert_eq!(in_use(&device.port), (0, 0));
        finish(fixture, device);
    });
}

#[switch_test_support::pinned_test]
fn spare_returns_on_into_port_and_on_drop() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 4);
        drop(device.transmit(NOW).unwrap());
        assert!(device.spare.is_some());
        let port = device.into_port();
        assert_eq!(in_use(&port), (0, 0));
        port.try_close().unwrap();
        fixture.close().unwrap();
        assert_no_pools();

        let (fixture, mut device) = open(eal, 4, 4);
        drop(device.transmit(NOW).unwrap());
        assert_eq!(in_use(&device.port), (0, 1));
        drop(device);
        assert_no_pools();
        fixture.close().unwrap();
    });
}

fn frames(range: std::ops::Range<u8>) -> Vec<Vec<u8>> {
    range.map(|value| vec![value; 60]).collect()
}

#[switch_test_support::pinned_test]
fn flush_stops_after_the_first_short_burst_and_keeps_suffix() {
    with_test_eal(|eal| {
        // Bursts of four into a seven-slot ring: four, then three of four.
        let (fixture, mut device) = open(eal, 4, 12);
        for frame in frames(0..12) {
            send(&mut device, &frame);
        }
        let calls = tx_calls();
        assert_eq!(device.flush().unwrap(), 7);
        assert_eq!(tx_calls(), calls + 2);
        assert_eq!(pending(&device), frames(7..12));
        let sent: Vec<Vec<u8>> = peer_receive(&fixture, 16)
            .iter()
            .map(|m| m.data().to_vec())
            .collect();
        assert_eq!(sent, frames(0..7));
        // Drained ring: four, then the last one.
        assert_eq!(device.flush().unwrap(), 5);
        assert_eq!(tx_calls(), calls + 4);
        assert!(device.tx.is_empty());
        let sent: Vec<Vec<u8>> = peer_receive(&fixture, 16)
            .iter()
            .map(|m| m.data().to_vec())
            .collect();
        assert_eq!(sent, frames(7..12));
        finish(fixture, device);
    });
}

#[switch_test_support::pinned_test]
fn callback_panic_queues_nothing_and_releases() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 4);
        let token = device.transmit(NOW).unwrap();
        let unwound = catch_unwind(AssertUnwindSafe(|| {
            token.consume(60, |buf| {
                buf.fill(1);
                panic!("callback fails");
            })
        }));
        assert!(unwound.is_err());
        stage(&fixture, &mut device, b"reply panics");
        let frame = device.receive(NOW).unwrap().into_buf();
        assert_eq!(frame.as_slice(), b"reply panics");
        let tx = device.transmit(NOW).unwrap();
        let unwound = catch_unwind(AssertUnwindSafe(|| {
            tx.consume(60, |_| panic!("reply fails"));
        }));
        assert!(unwound.is_err());
        drop(frame);
        assert!(device.tx.is_empty() && device.rx.is_empty());
        assert_eq!(in_use(&device.port), (0, 0));
        finish(fixture, device);
    });
}

#[switch_test_support::pinned_test]
fn tx_pool_exhausted_still_receives_then_transmit_recovers() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 4);
        stage(&fixture, &mut device, b"received without a reply buffer");
        let held: Vec<Packet> =
            std::iter::from_fn(|| device.port.alloc_tx(device.port.frame_capacity())).collect();
        assert_eq!(held.len(), device.port.tx_pool_count());
        assert!(device.transmit(NOW).is_none());
        let rx = device.receive(NOW).unwrap();
        assert_eq!(rx.into_buf().as_slice(), b"received without a reply buffer");
        assert!(device.rx.is_empty());
        drop(held);
        device.transmit(NOW).unwrap().consume(60, |buf| buf.fill(5));
        assert_eq!(pending(&device), [vec![5; 60]]);
        assert_eq!(device.flush().unwrap(), 1);
        finish(fixture, device);
    });
}

#[switch_test_support::pinned_test]
fn full_pending_refuses_tx_tokens_until_flush_but_receives() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 2);
        let slots = device.tx.capacity();
        // The ring takes 7 packets; the flush below must drain every slot.
        assert!((2..=7).contains(&slots));
        for value in 0..slots as u8 {
            send(&mut device, &[value; 60]);
        }
        stage(&fixture, &mut device, b"needs no slot");
        assert!(device.transmit(NOW).is_none());
        assert_eq!(device.receive(NOW).unwrap().into_buf().as_slice(), b"needs no slot");
        assert_eq!(device.tx.capacity(), slots);
        assert_eq!(device.flush().unwrap(), slots);
        device.transmit(NOW).unwrap().consume(60, |buf| buf.fill(9));
        assert_eq!(pending(&device), [vec![9; 60]]);
        assert_eq!(device.flush().unwrap(), 1);
        finish(fixture, device);
    });
}

#[switch_test_support::pinned_test]
fn stack_l4_bad_verified_in_software_and_l4_good_trusted() {
    with_test_eal(|eal| {
        let fixture = Fixture::new();
        let mut port = unsafe { Port::open(eal, stack_port_config(&fixture, 4)) }.unwrap();
        enable_rx_checksum(&mut port);
        let syn = checksum_syn();
        let raw = rx_frame_bytes(&port, &syn);
        let pool = unsafe { (*raw).pool };
        let config = crate::StackConfig {
            ethernet: EthernetAddress([0x02, 0, 0, 0, 0, 1]),
            ipv4: smoltcp::wire::Ipv4Cidr::new(Ipv4Address::new(10, 0, 0, 1), 24),
            gateway: None,
            paths: &[],
            owned_ipv4: &[],
            random_seed: 1,
            neighbor_capacity: 4,
            max_sockets: 1,
            max_udp_sockets: 1,
            rx_staging: 4,
            tx_pending: 4,
        };
        let mut stack = crate::Stack::new(port, config, NOW).map_err(|(_, e)| e).unwrap();
        let socket = smoltcp::socket::tcp::Config {
            rx_capacity: 64, tx_capacity: 64, mss_cap: None,
        };
        let handle = stack.add_tcp(socket).unwrap();
        stack.tcp_mut(&handle).set_ack_delay(None);
        stack.listen(&handle, 80).unwrap();
        let udp = stack.add_udp(smoltcp::iface::UdpConfig {
            port: 80,
            local_addr: None,
            rx_queue: 1,
            tx_checksum: true,
            broadcast: false,
        }).unwrap();
        let arp = switch_test_kit::ring_port::arp(
            smoltcp::wire::ArpOperation::Reply,
            config.ethernet,
            (EthernetAddress([0x02, 0, 0, 0, 0, 2]), Ipv4Address::new(10, 0, 0, 2)),
            (config.ethernet, config.ipv4.address()),
        );
        produce(&fixture, &[switch_test_kit::wire::copy_into(pool, &arp)]);
        stack.turn(NOW, 4).unwrap();
        drop(peer_receive(&fixture, 16));
        produce(&fixture, &[raw]);
        stack.turn(NOW, 4).unwrap();
        let frames = peer_receive(&fixture, 16);
        let synack = frames.iter().find_map(|packet| {
            let eth = EthernetFrame::new_checked(packet.data()).unwrap();
            if eth.ethertype() != EthernetProtocol::Ipv4 { return None; }
            let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
            let tcp = TcpPacket::new_checked(ip.payload()).unwrap();
            Some(tcp.seq_number() + 1)
        }).unwrap();
        drop(frames);
        let inject = |bytes: &[u8], flags: u64| {
            let raw = switch_test_kit::wire::copy_into(pool, bytes);
            unsafe { (*raw).ol_flags = flags };
            produce(&fixture, &[raw]);
        };
        let mut ack = syn.clone();
        let mut tcp = TcpPacket::new_unchecked(&mut ack[34..]);
        tcp.set_syn(false);
        tcp.set_ack(true);
        tcp.set_seq_number(TcpSeqNumber(2));
        tcp.set_ack_number(synack);
        tcp.fill_checksum(&Ipv4Address::new(10, 0, 0, 2).into(), &Ipv4Address::new(10, 0, 0, 1).into());
        inject(&ack, 0);
        stack.turn(NOW, 4).unwrap();
        assert_eq!(stack.tcp(&handle).state(), smoltcp::socket::tcp::State::Established);
        drop(peer_receive(&fixture, 16));
        let mut data = ack;
        data.extend_from_slice(b"abc");
        let mut ip = Ipv4Packet::new_unchecked(&mut data[14..]);
        ip.set_total_len(43);
        ip.fill_checksum();
        let mut tcp = TcpPacket::new_unchecked(ip.payload_mut());
        tcp.fill_checksum(&Ipv4Address::new(10, 0, 0, 2).into(), &Ipv4Address::new(10, 0, 0, 1).into());
        data[50] ^= 1;
        let bad = RTE_MBUF_F_RX_IP_CKSUM_GOOD | RTE_MBUF_F_RX_L4_CKSUM_BAD;
        inject(&data, bad);
        let turn = stack.turn(NOW, 4).unwrap();
        assert_eq!((turn.rx_received, turn.rx_rejected), (1, 0));
        assert_eq!(stack.tcp(&handle).recv_queue(), 0);
        assert!(peer_receive(&fixture, 16).is_empty());
        inject(&data, RTE_MBUF_F_RX_IP_CKSUM_GOOD | RTE_MBUF_F_RX_L4_CKSUM_GOOD);
        stack.turn(NOW, 4).unwrap();
        assert_eq!(stack.tcp(&handle).recv_queue(), 3);
        let frames = peer_receive(&fixture, 16);
        assert_eq!(frames.len(), 1);
        let ip = Ipv4Packet::new_checked(&frames[0].data()[14..]).unwrap();
        assert_eq!(TcpPacket::new_checked(ip.payload()).unwrap().ack_number(), TcpSeqNumber(5));
        drop(frames);
        let mut bytes = udp_frame();
        bytes[..12].copy_from_slice(&syn[..12]);
        let mut ip = Ipv4Packet::new_unchecked(&mut bytes[14..]);
        ip.set_src_addr(Ipv4Address::new(10, 0, 0, 2));
        ip.set_dst_addr(Ipv4Address::new(10, 0, 0, 1));
        ip.fill_checksum();
        UdpPacket::new_unchecked(ip.payload_mut()).set_checksum(0);
        inject(&bytes, bad);
        stack.turn(NOW, 4).unwrap();
        assert_eq!(stack.udp_mut(&udp).recv().unwrap().payload(), b"data");
        let mut ip = Ipv4Packet::new_unchecked(&mut bytes[14..]);
        let mut packet = UdpPacket::new_unchecked(ip.payload_mut());
        packet.fill_checksum(&Ipv4Address::new(10, 0, 0, 2).into(), &Ipv4Address::new(10, 0, 0, 1).into());
        packet.payload_mut()[0] ^= 1;
        inject(&bytes, bad);
        stack.turn(NOW, 4).unwrap();
        assert!(stack.udp_mut(&udp).recv().is_none());
        stack.remove_tcp(handle);
        stack.remove_udp(udp);
        let port = stack.into_port();
        drop(peer_receive(&fixture, 16));
        port.try_close().unwrap();
        fixture.close().unwrap();
        assert_no_pools();
    });
}

fn frame_in_use(device: &Device) -> u32 {
    device.frame_pool().in_use_count()
}

/// A frame from `device`'s frame pool holding `payload`.
fn tx_frame(device: &Device, payload: &[u8]) -> ImmutableFrame {
    let mut frame = device.frame_source().alloc().unwrap();
    frame.as_mut()[..payload.len()].copy_from_slice(payload);
    frame.truncate(payload.len());
    frame.freeze()
}

/// Header bytes and checksum metadata a stack would write for one publish.
#[derive(Clone, Copy)]
struct Header {
    bytes: [u8; 64],
    len: usize,
    tx_checksum: Option<TxChecksum>,
}

impl Header {
    fn bytes(&self) -> &[u8] {
        &self.bytes[..self.len]
    }

    fn bytes_mut(&mut self) -> &mut [u8] {
        &mut self.bytes[..self.len]
    }
}

/// `len` header bytes counting up from `first`.
fn tx_header(len: usize, first: u8, tx_checksum: Option<TxChecksum>) -> Header {
    let mut header = Header { bytes: [0; 64], len, tx_checksum };
    for (index, byte) in header.bytes_mut().iter_mut().enumerate() {
        *byte = first.wrapping_add(index as u8);
    }
    header
}

/// A stack's publish: the header written in front of the payload while the
/// frame is unique, then the token consumed.
trait Publish {
    fn publish(self, header: Header, frame: ImmutableFrame);
    fn publish_retain(self, header: Header, frame: ImmutableFrame) -> ImmutableFrame;
}

impl<T: phy::FrameToken> Publish for T {
    fn publish(self, header: Header, frame: ImmutableFrame) {
        let mut frame = frame.try_own().unwrap();
        // SAFETY: the device test producer allocated this unique frame.
        unsafe { phy::frame_headroom(&mut frame, header.len) }.0.copy_from_slice(header.bytes());
        self.consume(frame.freeze(), header.len, header.tx_checksum);
    }

    fn publish_retain(self, header: Header, frame: ImmutableFrame) -> ImmutableFrame {
        let mut frame = frame.try_own().unwrap();
        // SAFETY: the device test producer allocated this unique frame.
        unsafe { phy::frame_headroom(&mut frame, header.len) }.0.copy_from_slice(header.bytes());
        self.consume_retain(frame.freeze(), header.len, header.tx_checksum)
    }
}

fn wire(header: &Header, payload: &[u8]) -> Vec<u8> {
    [header.bytes(), payload].concat()
}

fn mbuf(frame: &ImmutableFrame) -> &switch_dpdk_sys::rte_mbuf {
    // SAFETY: the frame's reference keeps its mbuf live; only read here.
    unsafe { &*phy::frame_mbuf(frame).as_ptr() }
}

/// (data_off, data_len, pkt_len, nb_segs, refcnt) of the frame's mbuf.
fn layout(frame: &ImmutableFrame) -> (u16, u16, u32, u16, u16) {
    let m = mbuf(frame);
    (m.data_off(), m.data_len(), m.pkt_len(), m.nb_segs(), m.refcnt())
}

fn ring_bytes(fixture: &Fixture) -> Vec<Vec<u8>> {
    peer_receive(fixture, 16).iter().map(|m| m.data().to_vec()).collect()
}

#[switch_test_support::pinned_test]
fn send_unique_in_place() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 4);
        let payload = b"unique payload";
        let frame = tx_frame(&device, payload);
        let owner = unsafe { phy::frame_mbuf(&frame) };
        let header = tx_header(42, 0x10, None);
        device.transmit_frame(NOW).unwrap().publish(header, frame);
        assert_eq!(device.pending(), 1);
        assert_eq!(device.tx[0].as_ptr(), owner.as_ptr());
        let m = unsafe { &*device.tx[0].as_ptr() };
        let len = 42 + payload.len();
        assert_eq!(
            (m.data_off(), m.data_len(), m.pkt_len(), m.nb_segs(), m.refcnt()),
            (FRAME_DATA_OFF - 42, len as u16, len as u32, 1, 1)
        );
        assert_eq!(tx_metadata(&device.tx[0]), (0, 0, 0, 0));
        assert_eq!(pending(&device), [wire(&header, payload)]);
        assert_eq!((in_use(&device.port), frame_in_use(&device)), ((0, 0), 1));
        assert_eq!(device.flush(), Ok(1));
        assert_eq!(ring_bytes(&fixture), [wire(&header, payload)]);
        assert_eq!(frame_in_use(&device), 0);
        finish(fixture, device);
    });
}

#[switch_test_support::pinned_test]
fn consume_retain_shares_and_sets_offload_metadata() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 4);
        enable_tx_tcp_checksum(&mut device.port);
        let payload = b"tcp payload";
        let frame = tx_frame(&device, payload);
        let owner = unsafe { phy::frame_mbuf(&frame) };
        let checksum = Some(TxChecksum::Tcp { ip_header_len: 20, tcp_header_len: 20 });
        let header = tx_header(54, 0x20, checksum);
        let frame = device.transmit_frame(NOW).unwrap().publish_retain(header, frame);
        assert_eq!(unsafe { phy::frame_mbuf(&frame) }, owner);
        assert_eq!(frame.as_ref(), payload);
        let len = 54 + payload.len();
        assert_eq!(layout(&frame), (FRAME_DATA_OFF - 54, len as u16, len as u32, 1, 2));
        assert_eq!(
            tx_metadata(&device.tx[0]),
            (RTE_MBUF_F_TX_IPV4 | RTE_MBUF_F_TX_TCP_CKSUM, 14, 20, 20)
        );
        assert_eq!(pending(&device), [wire(&header, payload)]);
        assert_eq!((in_use(&device.port), frame_in_use(&device)), ((0, 0), 1));
        let mut faults = Faults::default();
        faults.tx_accept_limit = Some(0);
        let guard = FaultGuard::new(faults);
        assert_eq!(device.flush(), Ok(0));
        drop(guard);
        assert_eq!(device.flush(), Ok(1));
        drop(frame);
        drop(peer_receive(&fixture, 16));
        assert_eq!(frame_in_use(&device), 0);
        finish(fixture, device);
    });
}

#[switch_test_support::pinned_test]
fn retained_frame_freed_once_in_both_orders() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 4);
        let payload = b"retained";
        let first = tx_header(54, 0x30, None);

        // ACK before TX completion.
        let frame = tx_frame(&device, payload);
        let frame = device.transmit_frame(NOW).unwrap().publish_retain(first, frame);
        assert_eq!(device.flush(), Ok(1));
        assert_eq!(layout(&frame).4, 2);
        drop(frame);
        assert_eq!(frame_in_use(&device), 1);
        assert_eq!(ring_bytes(&fixture), [wire(&first, payload)]);
        assert_eq!(frame_in_use(&device), 0);

        // TX completion before ACK, then an in-place retransmit.
        let frame = tx_frame(&device, payload);
        let frame = device.transmit_frame(NOW).unwrap().publish_retain(first, frame);
        assert_eq!(device.flush(), Ok(1));
        assert_eq!(ring_bytes(&fixture), [wire(&first, payload)]);
        assert_eq!(frame_in_use(&device), 1);
        assert!(mbuf(&frame).refcnt() == 1);
        let again = tx_header(54, 0x80, None);
        let frame = device.transmit_frame(NOW).unwrap().publish_retain(again, frame);
        assert_eq!(layout(&frame).4, 2);
        assert_eq!(pending(&device), [wire(&again, payload)]);
        assert_eq!(device.flush(), Ok(1));
        assert_eq!(ring_bytes(&fixture), [wire(&again, payload)]);
        assert_eq!(frame_in_use(&device), 1);
        assert_eq!(in_use(&device.port), (0, 0));
        drop(frame);
        assert_eq!(frame_in_use(&device), 0);
        finish(fixture, device);
    });
}

#[switch_test_support::pinned_test]
fn foreign_pool_frame_panics() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 4);
        let foreign = std::rc::Rc::new(
            unsafe {
                FramePool::new(
                    PoolConfig {
                        name: c"device_foreign_frame",
                        count: 7,
                        cache_size: 2,
                        data_room_size: switch_dpdk_sys::RTE_PKTMBUF_HEADROOM as u16 + 1514,
                        socket_id: -1,
                    },
                    1472,
                )
            }
            .unwrap(),
        );
        let source = TxSource::new(foreign.clone());
        for retain in [false, true] {
            let mut frame = source.alloc().unwrap();
            frame.truncate(4);
            let frame = frame.freeze();
            let panic = catch_unwind(AssertUnwindSafe(|| {
                let token = device.transmit_frame(NOW).unwrap();
                let header = tx_header(42, 0, None);
                if retain {
                    drop(token.publish_retain(header, frame));
                } else {
                    token.publish(header, frame);
                }
            }))
            .unwrap_err();
            let message = panic.downcast_ref::<String>().unwrap();
            assert!(message.contains("TCP socket moved between Stacks"), "{message}");
            assert_eq!(device.pending(), 0);
            assert_eq!(foreign.in_use_count(), 0);
        }
        drop((source, foreign));
        assert_eq!(frame_in_use(&device), 0);
        finish(fixture, device);
    });
}

#[switch_test_support::pinned_test]
fn tx_prepare_writes_header_only() {
    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 4);
        enable_tx_tcp_checksum(&mut device.port);
        let full = tcp_frame();
        // tcp_frame has IP and TCP options: 14 + 24 + 32 = 70 header bytes.
        let (headers, payload) = full.split_at(70);
        let mut header = tx_header(54, 0, Some(TxChecksum::Tcp { ip_header_len: 20, tcp_header_len: 20 }));
        // Same frame without options: Ethernet, 20-byte IP, 20-byte TCP.
        header.bytes_mut()[..14].copy_from_slice(&headers[..14]);
        header.bytes_mut()[14..34].copy_from_slice(&headers[14..34]);
        header.bytes_mut()[14] = 0x45;
        let total = (20 + 20 + payload.len()) as u16;
        header.bytes_mut()[16..18].copy_from_slice(&total.to_be_bytes());
        header.bytes_mut()[34..54].copy_from_slice(&headers[38..58]);
        header.bytes_mut()[46] = 0x50;
        Ipv4Packet::new_unchecked(&mut header.bytes_mut()[14..]).fill_checksum();
        let frame = tx_frame(&device, payload);
        let frame = device.transmit_frame(NOW).unwrap().publish_retain(header, frame);
        let mut faults = Faults::default();
        faults.tx_accept_limit = Some(0);
        let guard = FaultGuard::new(faults);
        assert_eq!(device.flush(), Ok(0));
        drop(guard);
        let raw = device.tx[0].as_ptr();
        assert_eq!(unsafe { switch_dpdk_sys::dpdk_raw_net_intel_cksum_prepare(raw) }, 0);
        let published = pending(&device).remove(0);
        let changed: Vec<_> = (0..54).filter(|&i| published[i] != header.bytes()[i]).collect();
        assert!(changed.iter().all(|i| (50..52).contains(i)), "{changed:?}");
        assert!(!changed.is_empty());
        assert_eq!(&published[54..], payload);
        assert_eq!(frame.as_ref(), payload);
        assert_eq!(device.flush(), Ok(1));
        drop(frame);
        drop(peer_receive(&fixture, 16));
        assert_eq!(frame_in_use(&device), 0);
        finish(fixture, device);
    });
}

#[switch_test_support::pinned_test]
fn retransmit_with_tx_checksum_offload() {
    use smoltcp::socket::tcp::State;
    use smoltcp::wire::{ArpOperation, ArpPacket, ArpRepr};

    with_test_eal(|eal| {
        let (fixture, mut device) = open(eal, 4, 4);
        enable_tx_tcp_checksum(&mut device.port);
        let mut config = Config::new(Side::A.mac().into());
        config.random_seed = 1;
        let mut iface = Interface::new(config, &mut device, NOW);
        iface.update_ip_addrs(|addrs| {
            addrs.push(IpCidr::new(Side::A.ip().into(), 24)).unwrap();
        });
        let mut sockets = TcpSet::new(64);
        let handle = sockets.add_admitted(
            &pair::tcp_socket_sized(4096),
            1500,
            device.frame_source(),
        );
        sockets.get_mut(handle).set_ack_delay(None);
        let arp = ArpRepr::EthernetIpv4 {
            operation: ArpOperation::Reply,
            source_hardware_addr: Side::B.mac(),
            source_protocol_addr: Side::B.ip(),
            target_hardware_addr: Side::A.mac(),
            target_protocol_addr: Side::A.ip(),
        };
        let mut bytes = vec![0; 14 + arp.buffer_len()];
        let mut eth = EthernetFrame::new_unchecked(&mut bytes);
        eth.set_src_addr(Side::B.mac());
        eth.set_dst_addr(Side::A.mac());
        eth.set_ethertype(EthernetProtocol::Arp);
        arp.emit(&mut ArpPacket::new_unchecked(eth.payload_mut()));
        stage(&fixture, &mut device, &bytes);
        iface.poll_ingress_single(NOW, &mut device, &mut sockets);
        sockets.connect(handle, iface.context(), (Side::B.ip(), 80), (Side::A.ip(), 49152))
            .unwrap();
        iface.poll_egress(NOW, &mut device, &mut sockets);
        assert_eq!(device.flush(), Ok(1));
        let syn = peer_receive(&fixture, 16);
        let mut syn_bytes = syn[0].data().to_vec();
        TcpPacket::new_unchecked(&mut syn_bytes[34..])
            .fill_checksum(&Side::A.ip().into(), &Side::B.ip().into());
        let local_seq = pair::segment(&syn_bytes, Side::A).seq_number + 1;
        drop(syn);
        let reply = TcpRepr {
            src_port: 80,
            dst_port: 49152,
            control: TcpControl::Syn,
            seq_number: TcpSeqNumber(100),
            ack_number: Some(local_seq),
            window_len: 4096,
            window_scale: None,
            max_seg_size: Some(1460),
            sack_permitted: false,
            sack_ranges: [None; 3],
            timestamp: None,
            payload: &[],
        };
        stage(&fixture, &mut device, &pair::tcp_frame(Side::B, &reply));
        iface.poll_ingress_single(NOW, &mut device, &mut sockets);
        assert_eq!(sockets.get(handle).state(), State::Established);
        iface.poll_egress(NOW, &mut device, &mut sockets);
        assert_eq!(device.flush(), Ok(1));
        drop(peer_receive(&fixture, 16));

        let payload = b"offloaded payload";
        assert_eq!(sockets.get_mut(handle).send_slice(payload), Ok(payload.len()));
        let offload = (RTE_MBUF_F_TX_IPV4 | RTE_MBUF_F_TX_TCP_CKSUM, 14, 20, 20);
        let mut published = None;
        for attempt in 0..2 {
            if attempt == 0 {
                iface.poll_egress(NOW, &mut device, &mut sockets);
            } else {
                // poll_at is advisory and may be early: poll at each deadline
                // until the RTO fires.
                let mut at = NOW;
                for _ in 0..8 {
                    if !device.tx.is_empty() {
                        break;
                    }
                    at = iface.poll_at(at, &mut sockets).expect("RTO deadline");
                    iface.poll_egress(at, &mut device, &mut sockets);
                }
            }
            assert_eq!(device.tx.len(), 1, "attempt {attempt}");
            let raw = device.tx[0].as_ptr();
            assert_eq!(*published.get_or_insert(raw), raw, "republished in place");
            // SAFETY: the pending packet keeps this frame-pool mbuf alive.
            let m = unsafe { &*raw };
            assert_eq!(m.pool, device.frame_pool().mempool());
            assert_eq!((m.data_off(), m.refcnt(), m.nb_segs()), (FRAME_DATA_OFF - 54, 2, 1));
            assert_eq!(tx_metadata(&device.tx[0]), offload);
            let calls = prepare_calls();
            assert_eq!(device.flush(), Ok(1));
            assert_eq!(prepare_calls(), calls + 1);
            let received = peer_receive(&fixture, 16);
            assert_eq!(received.len(), 1);
            let ip = Ipv4Packet::new_checked(&received[0].data()[14..]).unwrap();
            assert!(ip.verify_checksum());
            assert_eq!(TcpPacket::new_checked(ip.payload()).unwrap().checksum(), 0);
            // The NIC would fill the checksum; fill it to parse the segment.
            let mut filled = received[0].data().to_vec();
            TcpPacket::new_unchecked(&mut filled[34..])
                .fill_checksum(&Side::A.ip().into(), &Side::B.ip().into());
            let tcp = pair::segment(&filled, Side::A);
            assert_eq!((tcp.seq_number, tcp.payload), (local_seq, payload.as_slice()));
            drop(received);
            assert_eq!(m.refcnt(), 1);
        }
        assert_eq!(sockets.get(handle).retransmits(), 1);
        drop(sockets);
        assert_eq!(frame_in_use(&device), 0);
        finish(fixture, device);
    });
}

const UDP_OFFLOAD: (u64, u64, u64, u64) = (RTE_MBUF_F_TX_IPV4 | RTE_MBUF_F_TX_UDP_CKSUM, 14, 20, 8);

/// An Interface for Side A at 10.0.0.1/24 on `device` that has learned Side
/// B's MAC from an ARP reply.
fn udp_iface(fixture: &Fixture, device: &mut Device) -> Interface {
    use smoltcp::wire::{ArpOperation, ArpPacket, ArpRepr};

    let mut config = Config::new(Side::A.mac().into());
    config.random_seed = 1;
    let mut iface = Interface::new(config, device, NOW);
    iface.update_ip_addrs(|addrs| {
        addrs.push(IpCidr::new(Side::A.ip().into(), 24)).unwrap();
    });
    let arp = ArpRepr::EthernetIpv4 {
        operation: ArpOperation::Reply,
        source_hardware_addr: Side::B.mac(),
        source_protocol_addr: Side::B.ip(),
        target_hardware_addr: Side::A.mac(),
        target_protocol_addr: Side::A.ip(),
    };
    let mut bytes = vec![0; 14 + arp.buffer_len()];
    let mut eth = EthernetFrame::new_unchecked(&mut bytes);
    eth.set_src_addr(Side::B.mac());
    eth.set_dst_addr(Side::A.mac());
    eth.set_ethertype(EthernetProtocol::Arp);
    arp.emit(&mut ArpPacket::new_unchecked(eth.payload_mut()));
    stage(fixture, device, &bytes);
    iface.poll_ingress_single(NOW, device, &mut TcpSet::new(64));
    assert!(device.tx.is_empty());
    iface
}

fn udp_socket(
    iface: &Interface,
    udp: &mut smoltcp::iface::UdpSet,
    port: u16,
    tx_checksum: bool,
) -> smoltcp::iface::UdpHandle {
    udp.add(iface, smoltcp::iface::UdpConfig {
        port,
        local_addr: None,
        rx_queue: 1,
        tx_checksum,
        broadcast: false,
    })
    .unwrap()
}

/// A frame from `device`'s frame pool holding `payload`, and its mbuf.
fn app_frame(device: &Device, payload: &[u8]) -> (smoltcp::phy::ImmutableFrame, *mut switch_dpdk_sys::rte_mbuf) {
    let mut frame = smoltcp::phy::alloc_frame(device.frame_pool()).unwrap();
    frame.as_mut()[..payload.len()].copy_from_slice(payload);
    frame.truncate(payload.len());
    let frame = frame.freeze();
    // SAFETY: this device's producer allocated the frame.
    let raw = unsafe { phy::frame_mbuf(&frame) }.as_ptr();
    (frame, raw)
}

/// What a send could write in an unpublished frame mbuf: layout, offload
/// metadata and the 64 headroom bytes in front of the payload.
#[derive(Debug, PartialEq)]
struct FrameMbufState {
    layout: (u16, u16, u32),
    metadata: (u64, u64, u64, u64),
    headroom: Vec<u8>,
}

fn frame_mbuf_state(raw: *mut switch_dpdk_sys::rte_mbuf) -> FrameMbufState {
    // SAFETY: the test holds a reference to this frame mbuf; only read here.
    unsafe {
        let m = &*raw;
        FrameMbufState {
            layout: (m.data_off(), m.data_len(), m.pkt_len()),
            metadata: mbuf_tx_metadata(raw),
            headroom: std::slice::from_raw_parts(m.data_ptr().sub(64), 64).to_vec(),
        }
    }
}

fn refcnt(raw: *mut switch_dpdk_sys::rte_mbuf) -> u16 {
    // SAFETY: the test holds a reference to this frame mbuf; only read here.
    unsafe { (*raw).refcnt() }
}

fn send_udp_frame(
    iface: &mut Interface,
    device: &mut Device,
    udp: &mut smoltcp::iface::UdpSet,
    handle: smoltcp::iface::UdpHandle,
    to: smoltcp::wire::IpEndpoint,
    frame: smoltcp::phy::ImmutableFrame,
) -> Result<(), (smoltcp::phy::ImmutableFrame, smoltcp::iface::UdpSendError)> {
    iface.udp_send_frame(device, udp, handle, Some(to), frame)
}

#[switch_test_support::pinned_test]
fn udp_unique_frame_publishes_in_place_like_the_copy_path() {
    use smoltcp::iface::UdpSet;
    use smoltcp::wire::IpEndpoint;

    with_test_eal(|eal| {
        for (offload, tx_checksum) in [(true, true), (true, false), (false, true), (false, false)] {
            let (fixture, mut device) = open(eal, 4, 4);
            if offload {
                enable_tx_udp_checksum(&mut device.port);
            }
            let mut iface = udp_iface(&fixture, &mut device);
            let mut udp = UdpSet::new(1, device.frame_source());
            let to = IpEndpoint::new(Side::B.ip().into(), 80);
            let room = usize::from(device.frame_pool().room());
            assert_eq!(room, FRAME - 42);
            let metadata = if offload { UDP_OFFLOAD } else { (0, 0, 0, 0) };
            for len in [0, 8, room] {
                let payload: Vec<u8> = (0..len).map(|i| (i % 251) as u8 ^ 0x5a).collect();
                let handle = udp_socket(&iface, &mut udp, 49152, tx_checksum);
                let mut sent = Vec::new();
                for _ in 0..2 {
                    let (frame, raw) = app_frame(&device, &payload);
                    let tx_in_use = in_use(&device.port).1;
                    assert!(send_udp_frame(&mut iface, &mut device, &mut udp, handle, to, frame).is_ok());
                    assert_eq!(device.pending(), 1);
                    assert_eq!(device.tx[0].as_ptr(), raw);
                    let m = unsafe { &*raw };
                    let wire_len = 42 + len;
                    assert_eq!(
                        (m.data_off(), m.data_len(), m.pkt_len(), m.nb_segs(), m.refcnt()),
                        (FRAME_DATA_OFF - 42, wire_len as u16, wire_len as u32, 1, 1)
                    );
                    assert_eq!(m.pool, device.frame_pool().mempool());
                    assert_eq!(tx_metadata(&device.tx[0]), metadata);
                    assert_eq!((in_use(&device.port).1, frame_in_use(&device)), (tx_in_use, 1));
                    sent.push(device.tx[0].data().to_vec());
                    assert_eq!(device.flush(), Ok(1));
                    assert_eq!(ring_bytes(&fixture), [sent.last().unwrap().clone()]);
                    assert_eq!(frame_in_use(&device), 0);
                }
                assert_eq!(iface.udp_send(&mut device, &mut udp, handle, Some(to), &payload), Ok(()));
                assert_eq!(tx_metadata(&device.tx[0]), metadata);
                assert_eq!(sent, [device.tx[0].data(), device.tx[0].data()]);
                assert_eq!(device.flush(), Ok(1));
                drop(ring_bytes(&fixture));
                drop(udp.remove(handle));
            }
            finish(fixture, device);
        }
    });
}

#[switch_test_support::pinned_test]
fn udp_shared_frame_copies_into_a_new_frame() {
    use smoltcp::iface::UdpSet;
    use smoltcp::wire::IpEndpoint;

    with_test_eal(|eal| {
        for offload in [true, false] {
            let (fixture, mut device) = open(eal, 4, 4);
            if offload {
                enable_tx_udp_checksum(&mut device.port);
            }
            let mut iface = udp_iface(&fixture, &mut device);
            let mut udp = UdpSet::new(1, device.frame_source());
            let handle = udp_socket(&iface, &mut udp, 49152, true);
            let to = IpEndpoint::new(Side::B.ip().into(), 80);
            let payload = b"shared datagram";
            let (unique, _) = app_frame(&device, payload);
            assert!(send_udp_frame(&mut iface, &mut device, &mut udp, handle, to, unique).is_ok());
            let unique_bytes = device.tx[0].data().to_vec();
            let unique_metadata = tx_metadata(&device.tx[0]);
            assert_eq!(device.flush(), Ok(1));
            drop(ring_bytes(&fixture));

            let (kept, raw) = app_frame(&device, payload);
            let before = frame_mbuf_state(raw);
            let tx_in_use = in_use(&device.port).1;
            assert_eq!(refcnt(raw), 1);
            assert!(send_udp_frame(&mut iface, &mut device, &mut udp, handle, to, kept.clone()).is_ok());
            assert_eq!(frame_mbuf_state(raw), before);
            assert_eq!(refcnt(raw), 1);
            assert_eq!(device.pending(), 1);
            let m = unsafe { &*device.tx[0].as_ptr() };
            assert_ne!(device.tx[0].as_ptr(), raw);
            assert_eq!(m.pool, device.frame_pool().mempool());
            assert_eq!(m.nb_segs(), 1);
            assert_eq!(device.tx[0].data(), unique_bytes);
            assert_eq!(tx_metadata(&device.tx[0]), unique_metadata);
            assert_eq!(frame_in_use(&device), 2);
            assert_eq!(in_use(&device.port).1, tx_in_use);
            assert_eq!(device.flush(), Ok(1));
            assert_eq!(ring_bytes(&fixture), [unique_bytes]);
            assert_eq!(kept.as_ref(), payload);
            drop(kept);
            assert_eq!(frame_in_use(&device), 0);
            finish(fixture, device);
        }
    });
}

