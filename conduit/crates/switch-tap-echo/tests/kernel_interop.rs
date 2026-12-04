//! A Linux kernel TCP client talks to switch's EchoServer through kernel
//! socket -> kernel tap netdev -> net_tap PMD -> Port -> Stack, and back.
//! Needs CAP_NET_ADMIN and /dev/net/tun; sets an IPv4 address and the MTU on
//! the test netdev in the caller's network namespace. The gateway tests run
//! switch as the client of a kernel listener outside its subnet, adding that
//! address to the netdev with `ip` (iproute2).

use std::ffi::CStr;
use std::fs;
use std::io::{self, Read, Write};
use std::mem;
use std::net::{Ipv4Addr, Shutdown, SocketAddr, SocketAddrV4, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::panic::resume_unwind;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use dpdk_smoltcp::smoltcp::socket::tcp::{self, State};
use dpdk_smoltcp::smoltcp::time::Instant as StackInstant;
use dpdk_smoltcp::smoltcp::wire::{EthernetAddress, Ipv4Address, Ipv4Cidr};
use dpdk_smoltcp::{
    frame_reserve, Eal, Offloads, Port, PortConfig, Stack, StackConfig, TcpHandle,
    DEFAULT_NEIGHBOR_CAPACITY,
};
use switch_buffer::PoolConfig;
use switch_dpdk_sys::{rte_eth_conf, rte_eth_dev_conf_get, RTE_PKTMBUF_HEADROOM};
use switch_tap_echo::{serve, EchoServer};
use switch_test_kit::tap::TapVdev;
use switch_test_kit::wire::{in_use, pool_exists};
use switch_test_kit::with_eal;

const VDEV: &CStr = c"net_tap_kern";
const IFACE: &CStr = c"cdtap_kern";
const RX_POOL: &CStr = c"kern_rx";
const TX_POOL: &CStr = c"kern_tx";
const FRAME_POOL: &CStr = c"kern_frame";

const KERNEL_ADDR: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 1);
const NETMASK: Ipv4Addr = Ipv4Addr::new(255, 255, 255, 0);
const SWITCH_ADDR: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 2);
const ECHO_PORT: u16 = 8080;
const ECHO_BUFFER: usize = 128 * 1024;

const TRANSFER: usize = 1 << 20;
const MAX_CHUNK: usize = 64 * 1024;
const SEED: u64 = 0x9e37_79b9_7f4a_7c15;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const IO_TIMEOUT: Duration = Duration::from_secs(10);
const DEADLINE: Duration = Duration::from_secs(30);

// tcpi_options bits from linux/tcp.h.
const TCPI_OPT_TIMESTAMPS: u8 = 1;
const TCPI_OPT_SACK: u8 = 2;
const TCPI_OPT_WSCALE: u8 = 4;

/// IP MTU and the data room after headroom of both pools.
#[derive(Debug, Clone, Copy)]
struct PortSize {
    mtu: u16,
    room: u16,
}

const STANDARD: PortSize = PortSize {
    mtu: 1500,
    room: 2048,
};
const JUMBO: PortSize = PortSize {
    mtu: 9000,
    room: 9216,
};

fn port_config(port_id: u16, size: PortSize, buffer: usize) -> PortConfig<'static> {
    let socket = tcp::Config {
        rx_capacity: buffer,
        tx_capacity: buffer,
        mss_cap: None,
    };
    let mtu = usize::from(size.mtu);
    let count = |count: usize| u32::try_from(count).unwrap();
    let pool = |name, count| PoolConfig {
        name,
        count,
        cache_size: 8,
        data_room_size: RTE_PKTMBUF_HEADROOM as u16 + size.room,
        socket_id: -1,
    };
    PortConfig {
        port_id,
        mtu: size.mtu,
        rx_descriptors: 16,
        tx_descriptors: 16,
        rx_burst: 32,
        tx_burst: 32,
        queue_socket: -1,
        rx_pool: pool(RX_POOL, 8191),
        tx_pool: pool(TX_POOL, 127),
        frame_pool: pool(
            FRAME_POOL,
            count(frame_reserve(16, 32) + tcp::tx_mbuf_budget(&socket, mtu)).max(127),
        ),
        offloads: Offloads::default(),
    }
}

fn stack_config() -> StackConfig<'static> {
    let [a, b, c, d] = SWITCH_ADDR.octets();
    StackConfig {
        max_udp_sockets: 0,
        ethernet: EthernetAddress([0x02, 0, 0, 0, 0, 0x01]),
        ipv4: Ipv4Cidr::new(Ipv4Address::new(a, b, c, d), 24),
        gateway: None,
        paths: &[],
        owned_ipv4: &[],
        random_seed: 1,
        neighbor_capacity: DEFAULT_NEIGHBOR_CAPACITY,
        max_sockets: 2,
        rx_staging: 32,
        tx_pending: 32,
    }
}

fn open(eal: &Eal, tap: &TapVdev, size: PortSize) -> Port {
    unsafe { Port::open(eal, port_config(tap.port_id(), size, SWITCH_BUFFER)) }.unwrap()
}

fn sync_kernel_mtu(tap: &TapVdev, size: PortSize) {
    let mut conf: rte_eth_conf = unsafe { mem::zeroed() };
    assert_eq!(unsafe { rte_eth_dev_conf_get(tap.port_id(), &mut conf) }, 0);
    assert_eq!(conf.rxmode.mtu, u32::from(size.mtu));
    assert_eq!(tap.kernel_mtu(), 1500);
    tap.set_kernel_mtu(u32::from(size.mtu));
    assert_eq!(tap.kernel_mtu(), u32::from(size.mtu));
}

fn close(port: Port, tap: TapVdev) {
    port.try_close().unwrap();
    tap.close();
    for name in [RX_POOL, TX_POOL, FRAME_POOL] {
        assert!(!pool_exists(name));
    }
}

fn set_kernel_address() {
    let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC, 0) };
    assert!(fd >= 0, "socket(AF_INET): {}", io::Error::last_os_error());
    let socket = unsafe { OwnedFd::from_raw_fd(fd) };
    set_ipv4(&socket, libc::SIOCSIFADDR, "SIOCSIFADDR", KERNEL_ADDR);
    set_ipv4(&socket, libc::SIOCSIFNETMASK, "SIOCSIFNETMASK", NETMASK);
}

fn set_ipv4(socket: &OwnedFd, request: libc::Ioctl, name: &str, addr: Ipv4Addr) {
    let mut ifreq: libc::ifreq = unsafe { mem::zeroed() };
    let iface = IFACE.to_bytes();
    assert!(iface.len() < ifreq.ifr_name.len());
    for (dst, &src) in ifreq.ifr_name.iter_mut().zip(iface) {
        *dst = src as libc::c_char;
    }
    let sin = libc::sockaddr_in {
        sin_family: libc::AF_INET as libc::sa_family_t,
        sin_port: 0,
        sin_addr: libc::in_addr {
            s_addr: u32::from(addr).to_be(),
        },
        sin_zero: [0; 8],
    };
    ifreq.ifr_ifru.ifru_addr = unsafe { mem::transmute::<libc::sockaddr_in, libc::sockaddr>(sin) };
    let rc = unsafe { libc::ioctl(socket.as_raw_fd(), request, &mut ifreq) };
    assert_eq!(rc, 0, "{name}: {}", io::Error::last_os_error());
}

fn set_socket_option<T>(
    fd: &impl AsRawFd,
    level: libc::c_int,
    option: libc::c_int,
    name: &str,
    value: &T,
) {
    let rc = unsafe {
        libc::setsockopt(
            fd.as_raw_fd(),
            level,
            option,
            (value as *const T).cast(),
            mem::size_of::<T>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0, "{name}: {}", io::Error::last_os_error());
}

#[derive(Debug)]
struct Negotiated {
    options: u8,
    snd_wscale: u8,
    snd_mss: u32,
    advmss: u32,
}

fn negotiated(stream: &TcpStream) -> Negotiated {
    let mut info: libc::tcp_info = unsafe { mem::zeroed() };
    let mut len = mem::size_of::<libc::tcp_info>() as libc::socklen_t;
    let rc = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_INFO,
            (&mut info as *mut libc::tcp_info).cast(),
            &mut len,
        )
    };
    assert_eq!(rc, 0, "TCP_INFO: {}", io::Error::last_os_error());
    let end = mem::offset_of!(libc::tcp_info, tcpi_advmss) + mem::size_of::<u32>();
    assert!(len as usize >= end);
    const _: () = assert!(cfg!(target_endian = "little"));
    Negotiated {
        options: info.tcpi_options,
        snd_wscale: info.tcpi_snd_rcv_wscale & 0x0f,
        snd_mss: info.tcpi_snd_mss,
        advmss: info.tcpi_advmss,
    }
}

fn payload(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

fn chunk(call: usize) -> usize {
    call.wrapping_mul(7919) % MAX_CHUNK + 1
}

fn assert_linux_offers_tcp_options() {
    for name in ["tcp_timestamps", "tcp_sack", "tcp_window_scaling"] {
        let path = format!("/proc/sys/net/ipv4/{name}");
        let text = fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
        let value: u32 = text.trim().parse().unwrap();
        assert_ne!(value, 0, "{path} is 0: the client would not offer it");
    }
}

fn assert_echoed(echoed: &[u8], sent: &[u8]) {
    assert_eq!(echoed.len(), sent.len(), "echoed byte count");
    if let Some(at) = echoed.iter().zip(sent).position(|(a, b)| a != b) {
        panic!(
            "echoed byte {at} is {:#04x}, sent {:#04x}",
            echoed[at], sent[at]
        );
    }
}

fn connect() -> TcpStream {
    let server = SocketAddr::V4(SocketAddrV4::new(SWITCH_ADDR, ECHO_PORT));
    let stream = TcpStream::connect_timeout(&server, CONNECT_TIMEOUT).expect("connect");
    stream.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(IO_TIMEOUT)).unwrap();
    stream
}

fn reset_on_close(stream: &TcpStream) {
    let linger = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
    set_socket_option(
        stream,
        libc::SOL_SOCKET,
        libc::SO_LINGER,
        "SO_LINGER",
        &linger,
    );
}

fn stack_now(start: Instant) -> StackInstant {
    StackInstant::from_micros(i64::try_from(start.elapsed().as_micros()).unwrap())
}

fn serve_client_configured<T: Send + 'static>(
    deadline: Duration,
    size: PortSize,
    offloads: Offloads,
    client: impl FnOnce() -> T + Send + 'static,
) -> T {
    with_eal(|eal| {
        let tap = TapVdev::new(VDEV, IFACE);
        let mut config = port_config(tap.port_id(), size, ECHO_BUFFER);
        config.offloads = offloads;
        let port = unsafe { Port::open(eal, config) }.unwrap();
        sync_kernel_mtu(&tap, size);
        set_kernel_address();
        let start = Instant::now();
        let mut stack = Stack::new(port, stack_config(), StackInstant::ZERO)
            .map_err(|(_, error)| error)
            .unwrap();
        let mut echo = EchoServer::new(&mut stack, ECHO_PORT, 2, ECHO_BUFFER).unwrap();
        let listener_count = echo.handles().len();

        let client = thread::spawn(client);
        serve(&mut stack, &mut echo, start, |stack, echo| {
            assert!(
                start.elapsed() < deadline,
                "client not finished and connection not closed within {deadline:?}"
            );
            client.is_finished()
                && (0..listener_count)
                    .all(|slot| stack.tcp(&echo.handles()[slot]).state() == State::Listen)
        })
        .unwrap();
        let result = match client.join() {
            Ok(result) => result,
            Err(panic) => resume_unwind(panic),
        };

        drop(echo);
        let port = stack.into_port();
        if offloads.tx_tcp_checksum {
            let mut stats: switch_dpdk_sys::rte_eth_stats = unsafe { mem::zeroed() };
            assert_eq!(
                unsafe { switch_dpdk_sys::rte_eth_stats_get(tap.port_id(), &mut stats) },
                0
            );
            assert_eq!(
                stats.oerrors, 0,
                "net_tap TX errors with TCP checksum offload"
            );
        }
        assert_eq!(in_use(RX_POOL), u32::from(port.descriptor_counts().0));
        assert_eq!(in_use(TX_POOL), 0);
        close(port, tap);
        result
    })
}

fn echo_one_mebibyte_checked(check: impl FnOnce(&Negotiated)) -> Negotiated {
    let mut stream = connect();
    let negotiated = negotiated(&stream);
    check(&negotiated);
    let mut writer = stream.try_clone().unwrap();
    let data = payload(TRANSFER, SEED);
    let echoed = thread::scope(|scope| {
        let data = &data;
        let write = scope.spawn(move || {
            let mut sent = 0;
            let mut call = 0;
            while sent < data.len() {
                call += 1;
                let end = data.len().min(sent + chunk(call));
                writer.write_all(&data[sent..end]).expect("write");
                sent = end;
            }
            writer.shutdown(Shutdown::Write).expect("shutdown write");
        });
        let mut echoed = Vec::with_capacity(TRANSFER);
        stream.read_to_end(&mut echoed).expect("read echo");
        if let Err(panic) = write.join() {
            resume_unwind(panic);
        }
        echoed
    });
    assert_echoed(&echoed, &data);
    negotiated
}

#[switch_test_support::pinned_test]
fn linux_client_echoes_one_mebibyte_through_net_tap() {
    assert_linux_offers_tcp_options();
    let n = serve_client_configured(DEADLINE, STANDARD, Offloads::default(), || {
        echo_one_mebibyte_checked(|_| {})
    });
    // SACK + window scale = 2 (128 KiB RX buffer), timestamps declined, MSS 1460.
    assert_eq!(n.options, TCPI_OPT_SACK | TCPI_OPT_WSCALE);
    assert_eq!(n.snd_wscale, 2);
    assert_eq!(n.snd_mss, 1460);
}

#[switch_test_support::pinned_test]
fn tap_kernel_echo_with_tx_checksum_offload() {
    let offloads = Offloads {
        tx_tcp_checksum: true,
        tx_udp_checksum: false,
        ..Offloads::default()
    };
    serve_client_configured(DEADLINE, STANDARD, offloads, || {
        echo_one_mebibyte_checked(|_| {})
    });
}

#[switch_test_support::pinned_test]
fn kernel_jumbo_echo() {
    assert_linux_offers_tcp_options();
    serve_client_configured(DEADLINE, JUMBO, Offloads::default(), || {
        echo_one_mebibyte_checked(|n| {
            assert_eq!(n.options & TCPI_OPT_TIMESTAMPS, 0);
            assert_eq!(n.advmss, 8960);
            assert_eq!(n.snd_mss, 8960);
        })
    });
}

#[switch_test_support::pinned_test]
fn linux_client_reset_is_seen_and_server_relistens() {
    serve_client_configured(DEADLINE, STANDARD, Offloads::default(), || {
        // First connection: exchange data, then abort with RST (SO_LINGER {1, 0}).
        {
            let mut stream = connect();
            let data = payload(4096, SEED);
            stream.write_all(&data).expect("write");
            let mut echoed = vec![0; data.len()];
            stream.read_exact(&mut echoed).expect("read echo");
            assert_echoed(&echoed, &data);
            reset_on_close(&stream);
        }
        // Follow-up connection proves the server relistened cleanly after RST.
        let mut stream = connect();
        let data = payload(4096, SEED ^ 1);
        stream.write_all(&data).expect("write after rst");
        stream.shutdown(Shutdown::Write).expect("shutdown write");
        let mut echoed = Vec::new();
        stream.read_to_end(&mut echoed).expect("read after rst");
        assert_echoed(&echoed, &data);
    });
}

#[switch_test_support::pinned_test]
fn kernel_echo_with_held_rx() {
    with_eal(|eal| {
        const BUFFER: usize = 8192;
        const BYTES: usize = 64 * 1024;
        let tap = TapVdev::new(VDEV, IFACE);
        let port =
            unsafe { Port::open(eal, port_config(tap.port_id(), STANDARD, BUFFER)) }.unwrap();
        let descriptors = u32::from(port.descriptor_counts().0);
        sync_kernel_mtu(&tap, STANDARD);
        set_kernel_address();
        let start = Instant::now();
        let mut config = stack_config();
        config.max_sockets = 1;
        let mut stack = Stack::new(port, config, StackInstant::ZERO)
            .map_err(|(_, error)| error)
            .unwrap();
        let mut echo = EchoServer::new(&mut stack, ECHO_PORT, 1, BUFFER).unwrap();
        let client = thread::spawn(|| {
            let mut stream = connect();
            let data = payload(BYTES, SEED);
            let mut writer = stream.try_clone().unwrap();
            let echoed = thread::scope(|scope| {
                let data = &data;
                let write = scope.spawn(move || {
                    writer.write_all(data).expect("write");
                    writer.shutdown(Shutdown::Write).expect("shutdown write");
                });
                let mut echoed = Vec::new();
                stream.read_to_end(&mut echoed).expect("read echo");
                if let Err(panic) = write.join() {
                    resume_unwind(panic);
                }
                echoed
            });
            assert_echoed(&echoed, &data);
        });
        let mut next_read = Duration::from_millis(20);
        let mut max_held = 0u32;
        let mut read = 0usize;
        loop {
            let elapsed = start.elapsed();
            assert!(elapsed < DEADLINE, "slow kernel echo did not finish");
            let turn = stack.turn(stack_now(start), 32).unwrap();
            assert_eq!((turn.rx_rejected, turn.rx_staged), (0, 0));
            let held = in_use(RX_POOL)
                .checked_sub(descriptors)
                .expect("net_tap keeps its RX descriptor buffers");
            max_held = max_held.max(held);
            if elapsed >= next_read {
                let before = stack.tcp(&echo.handles()[0]).recv_queue();
                echo.step(&mut stack);
                let consumed = before
                    .checked_sub(stack.tcp(&echo.handles()[0]).recv_queue())
                    .expect("app step does not receive new bytes");
                read = read.checked_add(consumed).expect("read bytes fit usize");
                next_read = elapsed + Duration::from_millis(20);
            }
            if client.is_finished() && stack.tcp(&echo.handles()[0]).state() == State::Listen {
                break;
            }
            thread::sleep(Duration::from_millis(1));
        }
        if let Err(panic) = client.join() {
            resume_unwind(panic);
        }
        assert_eq!(read, BYTES);
        assert!(max_held > 0);
        drop(echo);
        let port = stack.into_port();
        assert_eq!(in_use(RX_POOL), descriptors);
        assert_eq!(in_use(TX_POOL), 0);
        close(port, tap);
    });
}

// ============================================================================
// Off-subnet gateway tests
// ============================================================================

const OFF_SUBNET_ADDR: Ipv4Addr = Ipv4Addr::new(198, 51, 100, 1);
const OFF_SUBNET_PORT: u16 = 9000;
const SWITCH_CLIENT_PORT: u16 = 49152;
const OFF_SUBNET_TRANSFER: usize = 256 * 1024;
const SWITCH_BUFFER: usize = 64 * 1024;
const INGRESS_BUDGET: usize = 32;
const IDLE_SLEEP: Duration = Duration::from_millis(1);
/// Covers smoltcp's 1 s DISCOVERY_SILENT_TIME so at least one retry fires.
const NO_ROUTE_WINDOW: Duration = Duration::from_millis(1200);
const NO_ROUTE_TURN_SLEEP: Duration = Duration::from_millis(10);

fn run(program: &str, args: &[&str]) {
    let output = Command::new(program)
        .args(args)
        .output()
        .unwrap_or_else(|error| panic!("{program} {}: {error}", args.join(" ")));
    assert!(
        output.status.success(),
        "{program} {}: {}: {}",
        args.join(" "),
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}

fn connect_off_subnet<T>(
    gateway: Option<Ipv4Address>,
    drive: impl FnOnce(&mut Stack, TcpHandle, TcpListener, Instant) -> T,
) -> T {
    with_eal(|eal| {
        let tap = TapVdev::new(VDEV, IFACE);
        let port = open(eal, &tap, STANDARD);
        set_kernel_address();
        let off_subnet = format!("{OFF_SUBNET_ADDR}/32");
        run(
            "ip",
            &["address", "add", &off_subnet, "dev", IFACE.to_str().unwrap()],
        );
        let listener = TcpListener::bind(SocketAddrV4::new(OFF_SUBNET_ADDR, OFF_SUBNET_PORT))
            .expect("bind the off-subnet listener");
        let start = Instant::now();
        let config = StackConfig {
            max_udp_sockets: 0,
            gateway,
            ..stack_config()
        };
        let mut stack = Stack::new(port, config, StackInstant::ZERO)
            .map_err(|(_, error)| error)
            .unwrap();
        let handle = stack
            .add_tcp(tcp::Config {
                rx_capacity: SWITCH_BUFFER,
                tx_capacity: SWITCH_BUFFER,
                mss_cap: None,
            })
            .unwrap();
        stack
            .connect(
                &handle,
                (OFF_SUBNET_ADDR, OFF_SUBNET_PORT),
                SWITCH_CLIENT_PORT,
            )
            .unwrap();

        let result = drive(&mut stack, handle, listener, start);

        let port = stack.into_port();
        assert_eq!(in_use(RX_POOL), u32::from(port.descriptor_counts().0));
        assert_eq!(in_use(TX_POOL), 0);
        close(port, tap);
        result
    })
}

fn uninterrupted<T>(mut call: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    loop {
        match call() {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            result => return result,
        }
    }
}

fn echo_once(listener: TcpListener) {
    listener.set_nonblocking(true).unwrap();
    let started = Instant::now();
    let mut stream = loop {
        match uninterrupted(|| listener.accept()) {
            Ok((stream, peer)) => {
                let switch = SocketAddrV4::new(SWITCH_ADDR, SWITCH_CLIENT_PORT);
                assert_eq!(peer, SocketAddr::V4(switch));
                break stream;
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                assert!(
                    started.elapsed() < CONNECT_TIMEOUT,
                    "no connection within {CONNECT_TIMEOUT:?}"
                );
                thread::sleep(IDLE_SLEEP);
            }
            Err(error) => panic!("accept: {error}"),
        }
    };
    stream.set_nonblocking(false).unwrap();
    stream.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(IO_TIMEOUT)).unwrap();
    let mut buffer = vec![0; MAX_CHUNK];
    let mut echoed = 0;
    while echoed < OFF_SUBNET_TRANSFER {
        let n = uninterrupted(|| stream.read(&mut buffer)).expect("read");
        assert_ne!(n, 0, "EOF after {echoed} bytes");
        stream.write_all(&buffer[..n]).expect("write");
        echoed += n;
    }
    let n = uninterrupted(|| stream.read(&mut buffer)).expect("read");
    assert_eq!(n, 0, "data past the transfer");
}

#[switch_test_support::pinned_test]
fn switch_reaches_off_subnet_kernel_through_gateway() {
    let data = payload(OFF_SUBNET_TRANSFER, SEED);
    let echoed = connect_off_subnet(Some(KERNEL_ADDR), |stack, handle, listener, start| {
        thread::scope(|scope| {
            let mut kernel = Some(scope.spawn(move || echo_once(listener)));
            let mut sent = 0;
            let mut echoed = Vec::with_capacity(data.len());
            let mut closed = false;
            let mut time_wait_at: Option<Instant> = None;
            loop {
                assert!(
                    start.elapsed() < DEADLINE,
                    "echo and close not done within {DEADLINE:?}: {:?}, {} bytes echoed",
                    stack.tcp(&handle).state(),
                    echoed.len()
                );
                let turn = stack.turn(stack_now(start), INGRESS_BUDGET).unwrap();
                if kernel.as_ref().is_some_and(|k| k.is_finished()) {
                    kernel
                        .take()
                        .unwrap()
                        .join()
                        .unwrap_or_else(|panic| resume_unwind(panic));
                }
                let socket = stack.tcp_mut(&handle);
                let mut moved = false;
                if sent < data.len() && socket.can_send() {
                    let n = socket.send_slice(&data[sent..]).unwrap();
                    sent += n;
                    moved |= n != 0;
                }
                if sent == data.len() && !closed {
                    stack.close(&handle);
                    closed = true;
                    moved = true;
                }
                let socket = stack.tcp_mut(&handle);
                while socket.can_recv() {
                    let frame = socket.recv().unwrap().unwrap();
                    echoed.extend_from_slice(frame.payload());
                    moved = true;
                }
                match socket.state() {
                    State::Closed => panic!("connection closed without TIME-WAIT"),
                    State::TimeWait if kernel.is_none() => {
                        // Allow smoltcp's 10 ms delayed ACK for the kernel's FIN to flush.
                        let entered = *time_wait_at.get_or_insert_with(Instant::now);
                        if entered.elapsed() >= Duration::from_millis(25) {
                            break;
                        }
                    }
                    _ => {}
                }
                if turn.rx_received == 0 && turn.tx_accepted == 0 && !moved {
                    thread::sleep(IDLE_SLEEP);
                }
            }
            echoed
        })
    });
    assert_echoed(&echoed, &data);
}

#[switch_test_support::pinned_test]
fn switch_without_gateway_sends_nothing_off_subnet() {
    let (turns, tx_accepted) =
        connect_off_subnet(None, |stack, handle, _listener, start| {
            let mut turns = 0;
            let mut tx_accepted = 0;
            while start.elapsed() < NO_ROUTE_WINDOW {
                let turn = stack.turn(stack_now(start), INGRESS_BUDGET).unwrap();
                tx_accepted += turn.tx_accepted;
                turns += 1;
                assert_eq!(stack.tcp(&handle).state(), State::SynSent);
                thread::sleep(NO_ROUTE_TURN_SLEEP);
            }
            (turns, tx_accepted)
        });
    assert_eq!(tx_accepted, 0, "PMD accepted frames over {turns} turns");
}
