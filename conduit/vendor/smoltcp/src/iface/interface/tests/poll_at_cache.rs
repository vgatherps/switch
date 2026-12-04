use super::*;
use crate::iface::SocketHandle;
use crate::iface::socket_meta::Meta;
use crate::socket::tcp;
use crate::tests::{setup_eth, strip_eth, wrap_eth, TestingDevice};
use crate::time::Duration;

const LOCAL: Ipv4Address = Ipv4Address::new(192, 168, 1, 1);
const REMOTE: Ipv4Address = Ipv4Address::new(192, 168, 1, 2);
const START: Instant = Instant::from_millis_const(100);

fn socket() -> tcp::Socket<'static> {
    let mut socket = tcp::Socket::test_socket(64, 64);
    socket.set_ack_delay(None);
    socket
}

fn connect(iface: &mut Interface, sockets: &mut TcpSet<'static>, port: u16) -> SocketHandle {
    let mut socket = socket();
    socket
        .connect(iface.context(), (REMOTE, 65000), (LOCAL, port))
        .unwrap();
    sockets.add(socket)
}

fn segment(
    port: u16,
    control: TcpControl,
    seq: i32,
    ack: Option<TcpSeqNumber>,
) -> TcpRepr<'static> {
    TcpRepr {
        src_port: 65000,
        dst_port: port,
        control,
        seq_number: TcpSeqNumber(seq),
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
    assert_eq!(
        iface.poll_ingress_single(now, device, sockets),
        PollIngressSingleResult::SocketStateChanged
    );
    iface.poll_at(now, sockets);
}

fn take_tcp(device: &mut TestingDevice) -> (u16, TcpControl, TcpSeqNumber, Vec<u8>) {
    let bytes = device.tx_queue.pop_front().unwrap();
    let ip = Ipv4Packet::new_checked(strip_eth(&bytes)).unwrap();
    assert!(ip.verify_checksum());
    assert_eq!((ip.src_addr(), ip.dst_addr()), (LOCAL, REMOTE));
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
) -> (SocketHandle, TcpSeqNumber) {
    let handle = connect(iface, sockets, 1234);
    assert_eq!(iface.poll_at(START, sockets), Some(Instant::ZERO));
    iface.poll_egress(START, device, sockets);
    let PollAt::Time(deadline) = sockets.get(handle).poll_at() else {
        panic!("SYN has no retransmit timer");
    };
    assert_wake_by(iface, sockets, START, deadline);
    let (port, control, seq, payload) = take_tcp(device);
    assert_eq!((port, control), (1234, TcpControl::Syn));
    assert!(payload.is_empty());
    receive(
        iface,
        sockets,
        device,
        START,
        segment(1234, TcpControl::Syn, 100, Some(seq + 1)),
    );
    assert_eq!(sockets.get(handle).state(), tcp::State::Established);
    iface.poll_egress(START, device, sockets);
    assert_eq!(iface.poll_at(START, sockets), None);
    let (_, control, _, payload) = take_tcp(device);
    assert_eq!(control, TcpControl::None);
    assert!(payload.is_empty());
    assert!(device.tx_queue.is_empty());
    (handle, seq + 1)
}

/// The cached wake is in the future and no later than `deadline`.
fn assert_wake_by(iface: &mut Interface, sockets: &mut TcpSet, now: Instant, deadline: Instant) {
    let wake = iface.poll_at(now, sockets).expect("no wake scheduled");
    assert!(now < wake && wake <= deadline, "wake {wake:?} not in ({now:?}, {deadline:?}]");
}

#[test]
fn deadline_follows_app_change_without_ingress() {
    let (mut iface, mut sockets, mut device) = setup_eth();
    let (handle, seq) = establish(&mut iface, &mut sockets, &mut device);
    sockets.get_mut(handle).seed_rto(Duration::from_millis(100));
    assert_eq!(iface.poll_at(START, &mut sockets), None);
    assert_eq!(sockets.get_mut(handle).send_slice(b"abc"), Ok(3));
    assert_eq!(iface.poll_at(START, &mut sockets), Some(Instant::ZERO));
    iface.poll_egress(START, &mut device, &mut sockets);
    assert_wake_by(&mut iface, &mut sockets, START, START + Duration::from_millis(100));
    let armed = sockets.get(handle).poll_at();
    assert_eq!(armed, PollAt::Time(START + Duration::from_millis(100)));
    assert_eq!(take_tcp(&mut device).3, b"abc");
    sockets.get_mut(handle).seed_rto(Duration::from_millis(300));
    assert_wake_by(&mut iface, &mut sockets, START, START + Duration::from_millis(100));
    assert_eq!(sockets.get(handle).poll_at(), armed);
    receive(&mut iface, &mut sockets, &mut device, START,
        segment(1234, TcpControl::None, 101, Some(seq + 3)));
    assert_eq!(iface.poll_at(START, &mut sockets), None);
    // The ACK's 0 µs RTT sample moved the estimate off the seed; fix it again.
    sockets.get_mut(handle).seed_rto(Duration::from_millis(300));
    assert_eq!(sockets.get_mut(handle).send_slice(b"def"), Ok(3));
    iface.poll_egress(START, &mut device, &mut sockets);
    assert_eq!(take_tcp(&mut device).3, b"def");
    assert_wake_by(&mut iface, &mut sockets, START, START + Duration::from_millis(300));
    assert_eq!(
        sockets.get(handle).poll_at(),
        PollAt::Time(START + Duration::from_millis(300))
    );
    assert!(device.rx_queue.is_empty());
}

#[test]
fn remove_and_reuse_resets_deadline() {
    let (mut iface, mut sockets, mut device) = setup(Medium::Ethernet);
    let handle = connect(&mut iface, &mut sockets, 1234);
    assert_eq!(iface.poll_at(START, &mut sockets), Some(Instant::ZERO));
    iface.poll_egress(START, &mut device, &mut sockets);
    assert_wake_by(&mut iface, &mut sockets, START, START + Meta::DISCOVERY_SILENT_TIME);
    assert_eq!(sockets.waiting, vec![0]);
    let slot = sockets.waiting[0];
    sockets.remove(handle);
    assert!(sockets.waiting.is_empty());
    assert_eq!(iface.poll_at(START, &mut sockets), None);
    let mut listener = socket();
    listener.listen(1234).unwrap();
    let reused = sockets.add(listener);
    assert_eq!(reused, sockets.handle_at(slot));
    assert_ne!(reused, handle);
    assert_eq!(iface.poll_at(START, &mut sockets), None);
    sockets.remove(reused);
    connect(&mut iface, &mut sockets, 1234);
    assert_eq!(iface.poll_at(START, &mut sockets), Some(Instant::ZERO));
    assert!(sockets.waiting.is_empty());
}

