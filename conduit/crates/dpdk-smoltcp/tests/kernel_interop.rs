mod tap_port {
    // A net_tap Port exchanging real frames with an AF_PACKET socket on the
    // kernel side of its tap netdev. Needs CAP_NET_ADMIN, CAP_NET_RAW and
    // /dev/net/tun.

    use std::collections::VecDeque;
    use std::ffi::CStr;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::time::{Duration, Instant};

    use switch_test_kit::tap::{ifindex, TapVdev};
    use switch_test_kit::wire::{in_use, pool_exists};
    use switch_test_kit::with_eal;
    use dpdk_smoltcp::{device_info, Eal, Offloads, Packet, Port, PortConfig, PortError};
    use switch_buffer::PoolConfig;
    use switch_dpdk_sys::RTE_PKTMBUF_HEADROOM;

    const PORT_MAC: [u8; 6] = [0x02, 0, 0, 0, 0, 0x01];
    const TESTER_MAC: [u8; 6] = [0x02, 0, 0, 0, 0, 0x02];
    const MARKER_TYPE: [u8; 2] = [0x88, 0xb5];
    const DEADLINE: Duration = Duration::from_secs(2);
    /// After the expected frames, no further marker frame may arrive within this.
    const QUIET: Duration = Duration::from_millis(200);

    struct Names {
        vdev: &'static CStr,
        iface: &'static CStr,
        rx_pool: &'static CStr,
        tx_pool: &'static CStr,
        frame_pool: &'static CStr,
    }

    fn config(port_id: u16, names: &Names) -> PortConfig<'static> {
        let pool = |name| PoolConfig {
            name,
            count: 63,
            cache_size: 8,
            data_room_size: RTE_PKTMBUF_HEADROOM as u16 + 2048,
            socket_id: -1,
        };
        PortConfig {
            port_id,
            mtu: 1500,
            rx_descriptors: 16,
            tx_descriptors: 16,
            rx_burst: 8,
            tx_burst: 8,
            queue_socket: -1,
            rx_pool: pool(names.rx_pool),
            tx_pool: pool(names.tx_pool),
            frame_pool: pool(names.frame_pool),
            offloads: Offloads::default(),
        }
    }

    #[switch_test_support::pinned_test]
    fn device_info_reports_net_tap_driver_mac_and_mtu_limits() {
        let names = Names {
            vdev: c"net_tap_info",
            iface: c"cdtap_info",
            rx_pool: c"tap_info_rx",
            tx_pool: c"tap_info_tx",
            frame_pool: c"tap_info_fr",
        };
        with_eal(|eal| {
            let tap = TapVdev::new(names.vdev, names.iface);
            let info = device_info(eal, tap.port_id()).unwrap();
            assert_eq!(info.driver_name, "net_tap");
            assert_eq!(info.mac, [0x02, 0, 0, 0, 0, 0xfe]);
            assert!(info.min_mtu <= 1500);
            assert!(1500 <= info.max_mtu);
            assert_eq!(
                info.rx_capa & (RX_OFFLOAD_IPV4_CKSUM | RX_OFFLOAD_UDP_CKSUM | RX_OFFLOAD_TCP_CKSUM),
                RX_OFFLOAD_IPV4_CKSUM | RX_OFFLOAD_UDP_CKSUM | RX_OFFLOAD_TCP_CKSUM
            );
            assert_eq!(
                info.tx_capa & (TX_OFFLOAD_UDP_CKSUM | TX_OFFLOAD_TCP_CKSUM),
                TX_OFFLOAD_UDP_CKSUM | TX_OFFLOAD_TCP_CKSUM
            );
            assert!(matches!(
                device_info(eal, u16::MAX - 1),
                Err(PortError::Dpdk {
                    operation: "rte_eth_dev_info_get",
                    ..
                })
            ));
            tap.close();
        });
    }

    /// Create the tap vdev (kernel netdev `names.iface`, no persist) and open a
    /// Port on it; the vdev is returned first so it drops after the Port.
    fn open(eal: &Eal, names: &Names) -> (TapVdev, Port) {
        let tap = TapVdev::new(names.vdev, names.iface);
        let port = unsafe { Port::open(eal, config(tap.port_id(), names)) }.unwrap();
        (tap, port)
    }

    /// Close the Port, remove the vdev, and check the netdev and every pool are gone.
    fn close(tap: TapVdev, port: Port, names: &Names) {
        port.try_close().unwrap();
        tap.close();
        for name in [names.rx_pool, names.tx_pool, names.frame_pool] {
            assert!(!pool_exists(name));
        }
    }

    /// Ethernet frame of `len` bytes, EtherType 0x88B5, payload distinct per `marker`.
    fn frame(dst: [u8; 6], src: [u8; 6], len: usize, marker: u8) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(len);
        bytes.extend_from_slice(&dst);
        bytes.extend_from_slice(&src);
        bytes.extend_from_slice(&MARKER_TYPE);
        bytes.extend((0..len - 14).map(|offset| marker.wrapping_add(offset as u8)));
        bytes
    }

    fn to_port(len: usize, marker: u8) -> Vec<u8> {
        frame(PORT_MAC, TESTER_MAC, len, marker)
    }

    fn to_kernel(len: usize, marker: u8) -> Vec<u8> {
        frame(TESTER_MAC, PORT_MAC, len, marker)
    }

    fn is_marker(bytes: &[u8]) -> bool {
        bytes.get(12..14) == Some(&MARKER_TYPE[..])
    }

    /// Poll `rx_burst` until at least `limit` marker frames are staged or `until`
    /// passes; returns them in arrival order. Other frames (kernel IPv6 noise) are
    /// dropped. Every burst must reject nothing.
    fn poll_markers(port: &mut Port, limit: usize, until: Instant) -> Vec<Packet> {
        let mut staged = VecDeque::with_capacity(16);
        let mut markers = Vec::new();
        while markers.len() < limit && Instant::now() < until {
            let burst = port.rx_burst(&mut staged).unwrap();
            assert_eq!(burst.rejected, 0);
            markers.extend(staged.drain(..).filter(|packet| is_marker(packet.data())));
            if burst.accepted == 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        markers
    }

    /// Exactly `count` marker frames within the deadline, then none during the
    /// quiet interval nor in the final drain after it.
    fn receive_markers(port: &mut Port, count: usize) -> Vec<Packet> {
        let markers = poll_markers(port, count, Instant::now() + DEADLINE);
        assert_eq!(markers.len(), count, "marker frames received by the Port");
        let mut extra = poll_markers(port, 1, Instant::now() + QUIET);
        extra.extend(drain_markers(port));
        assert!(
            extra.is_empty(),
            "extra marker frame at the Port: {:02x?}",
            extra.first().map(|packet| packet.data())
        );
        markers
    }

    /// Call `rx_burst` until it returns nothing; returns the marker frames staged.
    /// Other frames are dropped; every burst must reject nothing.
    fn drain_markers(port: &mut Port) -> Vec<Packet> {
        let deadline = Instant::now() + DEADLINE;
        let mut staged = VecDeque::with_capacity(16);
        let mut markers = Vec::new();
        loop {
            assert!(Instant::now() < deadline, "RX never went idle");
            let burst = port.rx_burst(&mut staged).unwrap();
            assert_eq!(burst.rejected, 0);
            if burst.accepted == 0 {
                return markers;
            }
            markers.extend(staged.drain(..).filter(|packet| is_marker(packet.data())));
        }
    }

    /// Poll until `rx_burst` returns nothing; no marker frame may arrive. An empty
    /// burst makes pmd_rx_burst record the current RX trigger as seen, so the next
    /// frame is read only after its own signal.
    fn poll_until_idle(port: &mut Port) {
        assert!(
            drain_markers(port).is_empty(),
            "marker frame before sending"
        );
    }

    fn send_from_port(port: &mut Port, frames: &[Vec<u8>]) {
        let mut pending = VecDeque::with_capacity(frames.len());
        for bytes in frames {
            let mut packet = port.alloc_tx(bytes.len() as u16).unwrap();
            packet.data_mut().copy_from_slice(bytes);
            pending.push_back(packet.into());
        }
        assert_eq!(port.tx_burst(&mut pending), Ok(frames.len()));
    }

    /// AF_PACKET SOCK_RAW socket bound to one netdev, receiving every protocol.
    struct KernelSide {
        fd: OwnedFd,
    }

    impl KernelSide {
        fn bind(iface: &CStr) -> Self {
            let index = ifindex(iface);
            assert_ne!(index, 0);
            let protocol = (libc::ETH_P_ALL as u16).to_be();
            // SAFETY: plain syscall; the result is checked before use.
            let raw = unsafe {
                libc::socket(
                    libc::AF_PACKET,
                    libc::SOCK_RAW | libc::SOCK_CLOEXEC,
                    i32::from(protocol),
                )
            };
            assert!(raw >= 0, "socket: {}", std::io::Error::last_os_error());
            // SAFETY: `raw` is a fresh descriptor owned by nothing else.
            let fd = unsafe { OwnedFd::from_raw_fd(raw) };
            // SAFETY: sockaddr_ll is plain data; all-zero is a valid value.
            let mut address: libc::sockaddr_ll = unsafe { std::mem::zeroed() };
            address.sll_family = libc::AF_PACKET as u16;
            address.sll_protocol = protocol;
            address.sll_ifindex = index as i32;
            // SAFETY: `address` is a valid sockaddr_ll and its size is passed.
            let bound = unsafe {
                libc::bind(
                    fd.as_raw_fd(),
                    (&address as *const libc::sockaddr_ll).cast(),
                    size_of::<libc::sockaddr_ll>() as libc::socklen_t,
                )
            };
            assert_eq!(bound, 0, "bind: {}", std::io::Error::last_os_error());
            Self { fd }
        }

        fn send(&self, bytes: &[u8]) {
            // SAFETY: `bytes` is valid for reads of its length.
            let sent =
                unsafe { libc::send(self.fd.as_raw_fd(), bytes.as_ptr().cast(), bytes.len(), 0) };
            assert_eq!(
                sent,
                bytes.len() as isize,
                "send: {}",
                std::io::Error::last_os_error()
            );
        }

        /// One queued frame without blocking, skipping outgoing and non-marker
        /// frames; `None` once the socket queue is empty.
        fn take_marker(&self) -> Option<(Vec<u8>, u8)> {
            let mut buffer = [0u8; 2048];
            loop {
                // SAFETY: sockaddr_ll is plain data; all-zero is a valid value.
                let mut from: libc::sockaddr_ll = unsafe { std::mem::zeroed() };
                let mut from_len = size_of::<libc::sockaddr_ll>() as libc::socklen_t;
                // SAFETY: `buffer` and `from` are valid for writes of the lengths passed.
                let len = unsafe {
                    libc::recvfrom(
                        self.fd.as_raw_fd(),
                        buffer.as_mut_ptr().cast(),
                        buffer.len(),
                        libc::MSG_DONTWAIT,
                        (&mut from as *mut libc::sockaddr_ll).cast(),
                        &mut from_len,
                    )
                };
                if len < 0 {
                    let error = std::io::Error::last_os_error();
                    match error.kind() {
                        std::io::ErrorKind::WouldBlock => return None,
                        // The tap PMD's RX trigger is a real-time signal to this process.
                        std::io::ErrorKind::Interrupted => continue,
                        _ => panic!("recvfrom: {error}"),
                    }
                }
                let bytes = &buffer[..len as usize];
                if from.sll_pkttype != libc::PACKET_OUTGOING && is_marker(bytes) {
                    return Some((bytes.to_vec(), from.sll_pkttype));
                }
            }
        }

        /// Next marker frame and its pkttype before `until`. `None` only after a
        /// final nonblocking drain past `until` found none.
        fn next_marker(&self, until: Instant) -> Option<(Vec<u8>, u8)> {
            loop {
                if let Some(marker) = self.take_marker() {
                    return Some(marker);
                }
                let remaining = until.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return None;
                }
                let mut poll = libc::pollfd {
                    fd: self.fd.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                };
                // SAFETY: one valid pollfd.
                let ready = unsafe { libc::poll(&mut poll, 1, remaining.as_millis().max(1) as i32) };
                if ready < 0 {
                    let error = std::io::Error::last_os_error();
                    // The tap PMD's RX trigger is a real-time signal to this process.
                    assert_eq!(
                        error.kind(),
                        std::io::ErrorKind::Interrupted,
                        "poll: {error}"
                    );
                }
            }
        }

        /// Exactly `count` marker frames (with pkttype) within the deadline, then
        /// none during the quiet interval nor in the final drain after it.
        fn receive_markers(&self, count: usize) -> Vec<(Vec<u8>, u8)> {
            let deadline = Instant::now() + DEADLINE;
            let markers: Vec<_> = (0..count)
                .map(|index| {
                    self.next_marker(deadline).unwrap_or_else(|| {
                        panic!("{index} of {count} marker frames on the kernel side")
                    })
                })
                .collect();
            let extra = self.next_marker(Instant::now() + QUIET);
            assert!(
                extra.is_none(),
                "extra marker frame on the kernel side: {extra:02x?}"
            );
            markers
        }
    }

    #[switch_test_support::pinned_test]
    fn tap_port_exchanges_frames_with_kernel_netdev() {
        let names = Names {
            vdev: c"net_tap_xchg",
            iface: c"cdtap_xchg",
            rx_pool: c"tap_xchg_rx",
            tx_pool: c"tap_xchg_tx",
            frame_pool: c"tap_xchg_fr",
        };
        with_eal(|eal| {
            let (tap, mut port) = open(eal, &names);
            // tap_rx_queue_setup holds one RX buffer per descriptor while started.
            let rx_held = u32::from(port.descriptor_counts().0);
            assert_eq!(in_use(names.rx_pool), rx_held);
            assert_eq!(in_use(names.tx_pool), 0);
            let kernel = KernelSide::bind(names.iface);

            // Kernel → Port after the PMD has gone idle: the frame must arrive on its
            // own RX trigger, not on the burst tap_rx_queue_setup forces. The second idle
            // poll consumes the trigger of any late kernel noise frame.
            poll_until_idle(&mut port);
            std::thread::sleep(Duration::from_millis(50));
            poll_until_idle(&mut port);
            let after_idle = to_port(60, 0x08);
            kernel.send(&after_idle);
            let packets = receive_markers(&mut port, 1);
            assert_eq!(packets[0].data(), &after_idle[..]);
            drop(packets);

            // Kernel → Port: each frame once, exact bytes, in send order.
            let inbound = [to_port(60, 0x10), to_port(1514, 0x20)];
            for bytes in &inbound {
                kernel.send(bytes);
            }
            let packets = receive_markers(&mut port, 2);
            let received: Vec<_> = packets
                .iter()
                .map(|packet| packet.data().to_vec())
                .collect();
            assert_eq!(received, inbound);
            assert_eq!(in_use(names.rx_pool), rx_held + 2);
            drop(packets);
            assert_eq!(in_use(names.rx_pool), rx_held);

            // 20 frames queued at once span several 8-packet bursts. All are held:
            // 16 PMD buffers + 20 received fit the 63-buffer RX pool.
            // All 20 are queued before the first rx_burst, so pmd_rx_burst returns
            // full bursts until the queue empties.
            let queued: Vec<_> = (0..20).map(|index| to_port(60, 0x80 + index)).collect();
            for bytes in &queued {
                kernel.send(bytes);
            }
            let packets = receive_markers(&mut port, queued.len());
            let received: Vec<_> = packets
                .iter()
                .map(|packet| packet.data().to_vec())
                .collect();
            assert_eq!(received, queued);
            assert_eq!(in_use(names.rx_pool), rx_held + 20);
            drop(packets);
            assert_eq!(in_use(names.rx_pool), rx_held);

            // Port → kernel: pmd_tx_burst frees on acceptance; the netdev sees
            // frames addressed to another host.
            let outbound = [to_kernel(60, 0x30), to_kernel(1514, 0x40)];
            send_from_port(&mut port, &outbound);
            assert_eq!(in_use(names.tx_pool), 0);
            let expected: Vec<_> = outbound
                .iter()
                .map(|bytes| (bytes.clone(), libc::PACKET_OTHERHOST))
                .collect();
            assert_eq!(kernel.receive_markers(2), expected);

            drop(kernel);
            close(tap, port, &names);
        });
    }

    #[switch_test_support::pinned_test]
    fn tap_port_close_refuses_while_a_received_packet_is_held() {
        let names = Names {
            vdev: c"net_tap_held",
            iface: c"cdtap_held",
            rx_pool: c"tap_held_rx",
            tx_pool: c"tap_held_tx",
            frame_pool: c"tap_held_fr",
        };
        with_eal(|eal| {
            let (tap, mut port) = open(eal, &names);
            let kernel = KernelSide::bind(names.iface);
            let inbound = to_port(60, 0x50);
            kernel.send(&inbound);
            let held = receive_markers(&mut port, 1);
            assert_eq!(held[0].data(), &inbound[..]);
            drop(kernel);

            // Stopped and closed (tap_dev_close freed its RX buffers and the netdev is
            // gone); only the held packet keeps the pools alive.
            let (port, error) = port.try_close().unwrap_err();
            assert_eq!(error, PortError::OutstandingBuffers { rx: 1, tx: 0, frame: 0 });
            assert_eq!(ifindex(names.iface), 0);

            drop(held);
            close(tap, port, &names);
        });
    }

    // RTE_BIT64 values from rte_ethdev.h.
    const RX_OFFLOAD_IPV4_CKSUM: u64 = 1 << 1;
    const RX_OFFLOAD_UDP_CKSUM: u64 = 1 << 2;
    const RX_OFFLOAD_TCP_CKSUM: u64 = 1 << 3;
    const TX_OFFLOAD_UDP_CKSUM: u64 = 1 << 2;
    const TX_OFFLOAD_TCP_CKSUM: u64 = 1 << 3;

    /// net_tap advertises IPv4/TCP/UDP checksum offloads in both directions. A Port
    /// opened with `offloads` configures exactly `(rx, tx)` and still exchanges
    /// frames with the kernel.
    fn checksum_profile_opens(names: &Names, offloads: Offloads, expected: (u64, u64)) {
        with_eal(|eal| {
            let tap = TapVdev::new(names.vdev, names.iface);
            let config = PortConfig {
                offloads,
                ..config(tap.port_id(), names)
            };
            let mut port = unsafe { Port::open(eal, config) }.unwrap();
            let mut conf: switch_dpdk_sys::rte_eth_conf = unsafe { std::mem::zeroed() };
            assert_eq!(
                unsafe { switch_dpdk_sys::rte_eth_dev_conf_get(tap.port_id(), &mut conf) },
                0
            );
            assert_eq!((conf.rxmode.offloads, conf.txmode.offloads), expected);

            let kernel = KernelSide::bind(names.iface);
            let inbound = to_port(60, 0x80);
            kernel.send(&inbound);
            let received = receive_markers(&mut port, 1);
            assert_eq!(received[0].data(), &inbound[..]);
            drop(received);
            let outbound = to_kernel(60, 0x81);
            send_from_port(&mut port, std::slice::from_ref(&outbound));
            assert_eq!(
                kernel.receive_markers(1),
                [(outbound, libc::PACKET_OTHERHOST)]
            );
            drop(kernel);
            close(tap, port, names);
        });
    }

    #[switch_test_support::pinned_test]
    fn rx_checksum_profile_opens() {
        let names = Names {
            vdev: c"net_tap_rxck",
            iface: c"cdtap_rxck",
            rx_pool: c"tap_rxck_rx",
            tx_pool: c"tap_rxck_tx",
            frame_pool: c"tap_rxck_fr",
        };
        let offloads = Offloads {
            rx_timestamp: false,
            rx_checksum: true,
            tx_tcp_checksum: false,
            tx_udp_checksum: false,
        };
        checksum_profile_opens(
            &names,
            offloads,
            (RX_OFFLOAD_IPV4_CKSUM | RX_OFFLOAD_UDP_CKSUM | RX_OFFLOAD_TCP_CKSUM, 0),
        );
    }

    #[switch_test_support::pinned_test]
    fn tx_checksum_profile_opens() {
        let names = Names {
            vdev: c"net_tap_txck",
            iface: c"cdtap_txck",
            rx_pool: c"tap_txck_rx",
            tx_pool: c"tap_txck_tx",
            frame_pool: c"tap_txck_fr",
        };
        let offloads = Offloads {
            rx_timestamp: false,
            rx_checksum: false,
            tx_tcp_checksum: true,
            tx_udp_checksum: false,
        };
        checksum_profile_opens(&names, offloads, (0, TX_OFFLOAD_TCP_CKSUM));
    }

}

mod udp_kernel {
    // Linux kernel UDP sockets exchange datagrams with a Stack through net_tap.
    // Needs CAP_NET_ADMIN, CAP_NET_RAW and /dev/net/tun. Each test assigns an
    // IPv4 address and MTU to its own tap netdev.

    use std::ffi::CStr;
    use std::io;
    use std::mem;
    use std::net::{Ipv4Addr, SocketAddr, UdpSocket};
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::process::Command;
    use std::time::{Duration, Instant};

    use switch_test_kit::tap::{ifindex, TapVdev};
    use switch_test_kit::wire::{in_use, pool_exists};
    use switch_test_kit::with_eal;
    use dpdk_smoltcp::smoltcp::time::Instant as StackInstant;
    use dpdk_smoltcp::smoltcp::wire::{
        EthernetAddress, EthernetFrame, IpAddress, IpEndpoint, IpProtocol, Ipv4Address, Ipv4Cidr,
        Ipv4Packet, UdpPacket,
    };
    use dpdk_smoltcp::{
        Eal, Offloads, Port, PortConfig, Stack, StackConfig, UdpConfig, UdpDatagram, UdpHandle,
        UdpSendError, DEFAULT_NEIGHBOR_CAPACITY,
    };
    use switch_buffer::PoolConfig;
    use switch_dpdk_sys::RTE_PKTMBUF_HEADROOM;

    const KERNEL_ADDR: Ipv4Addr = Ipv4Addr::new(198, 18, 0, 1);
    const SWITCH_ADDR: Ipv4Addr = Ipv4Addr::new(198, 18, 0, 2);
    const PORT: u16 = 1234;
    const BURST: usize = 32;
    const DEADLINE: Duration = Duration::from_secs(10);
    const QUIET: Duration = Duration::from_millis(200);

    struct Names {
        vdev: &'static CStr,
        iface: &'static CStr,
        rx_pool: &'static CStr,
        tx_pool: &'static CStr,
        frame_pool: &'static CStr,
    }

    fn with_stack(eal: &Eal, names: Names, test: impl FnOnce(&mut Stack, Instant)) {
        with_stack_gateway(eal, names, None, Offloads::default(), test);
    }

    fn with_stack_offloads(
        eal: &Eal,
        names: Names,
        offloads: Offloads,
        test: impl FnOnce(&mut Stack, Instant),
    ) {
        with_stack_gateway(eal, names, None, offloads, test);
    }

    fn with_stack_gateway(
        eal: &Eal,
        names: Names,
        gateway: Option<Ipv4Address>,
        offloads: Offloads,
        test: impl FnOnce(&mut Stack, Instant),
    ) {
        let tap = TapVdev::new(names.vdev, names.iface);
        let pool = |name, count| PoolConfig {
            name,
            count,
            cache_size: 8,
            data_room_size: RTE_PKTMBUF_HEADROOM as u16 + 2048,
            socket_id: -1,
        };
        let config = PortConfig {
            port_id: tap.port_id(),
            mtu: 1500,
            rx_descriptors: 16,
            tx_descriptors: 16,
            rx_burst: 32,
            tx_burst: 32,
            queue_socket: -1,
            rx_pool: pool(names.rx_pool, 255),
            tx_pool: pool(names.tx_pool, 127),
            frame_pool: pool(names.frame_pool, 127),
            offloads,
        };
        // SAFETY: this thread owns the new tap and its Port. net_tap uses real
        // direct mbufs; the tap outlives Port close.
        let port = unsafe { Port::open(eal, config) }.unwrap();
        tap.set_kernel_mtu(1500);
        assert_eq!(tap.kernel_mtu(), 1500);
        set_kernel_address(names.iface);
        let [a, b, c, d] = SWITCH_ADDR.octets();
        let config = StackConfig {
            ethernet: EthernetAddress([0x02, 0, 0, 0, 0, 0x01]),
            ipv4: Ipv4Cidr::new(Ipv4Address::new(a, b, c, d), 24),
            gateway,
            paths: &[],
            owned_ipv4: &[],
            random_seed: 1,
            neighbor_capacity: DEFAULT_NEIGHBOR_CAPACITY,
            max_sockets: 1,
            max_udp_sockets: 1,
            rx_staging: BURST,
            tx_pending: BURST,
        };
        let mut stack = Stack::new(port, config, StackInstant::ZERO)
            .map_err(|(_, error)| error)
            .unwrap();
        test(&mut stack, Instant::now());
        let port = stack.into_port();
        assert_eq!(in_use(names.rx_pool), u32::from(port.descriptor_counts().0));
        assert_eq!(in_use(names.tx_pool), 0);
        assert_eq!(in_use(names.frame_pool), 0);
        port.try_close().unwrap();
        tap.close();
        for name in [names.rx_pool, names.tx_pool, names.frame_pool] {
            assert!(!pool_exists(name));
        }
    }

    #[switch_test_support::pinned_test]
    fn kernel_off_subnet_peer_through_gateway() {
        with_eal(|eal| {
            let iface = c"cdudp_gateway";
            let names = Names {
                vdev: c"net_tap_udpk_gateway",
                iface,
                rx_pool: c"udpk_gateway_rx",
                tx_pool: c"udpk_gateway_tx",
                frame_pool: c"udpk_gateway_fr",
            };
            let [a, b, c, d] = KERNEL_ADDR.octets();
            with_stack_gateway(
                eal,
                names,
                Some(Ipv4Address::new(a, b, c, d)),
                Offloads::default(),
                |stack, start| {
                    let remote = Ipv4Addr::new(198, 51, 100, 7);
                    let address = format!("{remote}/32");
                    let output = Command::new("ip")
                        .args(["address", "add", &address, "dev", iface.to_str().unwrap()])
                        .output()
                        .expect("ip address add");
                    assert!(
                        output.status.success(),
                        "ip address add: {}",
                        String::from_utf8_lossy(&output.stderr)
                    );
                    let kernel = UdpSocket::bind((remote, 0)).unwrap();
                    kernel.set_nonblocking(true).unwrap();
                    let peer = endpoint(kernel.local_addr().unwrap());
                    let handle = add_udp(stack, true);
                    send_switch(stack, start, &handle, Some(peer), b"to remote");
                    recv_kernel(stack, start, &kernel, b"to remote");
                    send_kernel(stack, start, &kernel, b"from remote");
                    let datagram = recv_switch(stack, start, &handle);
                    assert_eq!(datagram.src(), peer);
                    assert_eq!(datagram.payload(), b"from remote");
                    send_switch(
                        stack,
                        start,
                        &handle,
                        Some(datagram.src()),
                        datagram.payload(),
                    );
                    drop(datagram);
                    recv_kernel(stack, start, &kernel, b"from remote");
                    assert_eq!(stack.udp(&handle).rx_queued(), 0);
                    assert_kernel_quiet(stack, start, &kernel);
                },
            );
        });
    }

    struct UdpCapture(OwnedFd);

    impl UdpCapture {
        fn bind(iface: &CStr) -> Self {
            let protocol = (libc::ETH_P_IP as u16).to_be();
            // Protocol 0 receives nothing until bind names the interface and ETH_P_IP,
            // so no frame from another interface is queued first.
            // SAFETY: socket takes no pointers; its result is checked before use.
            let raw = unsafe { libc::socket(libc::AF_PACKET, libc::SOCK_RAW | libc::SOCK_CLOEXEC, 0) };
            assert!(raw >= 0, "socket(AF_PACKET): {}", io::Error::last_os_error());
            // SAFETY: raw is a fresh descriptor with no other owner.
            let fd = unsafe { OwnedFd::from_raw_fd(raw) };
            let index = ifindex(iface);
            assert_ne!(index, 0);
            // SAFETY: sockaddr_ll is plain data and zero is a valid initial value.
            let mut address: libc::sockaddr_ll = unsafe { mem::zeroed() };
            address.sll_family = libc::AF_PACKET as u16;
            address.sll_protocol = protocol;
            address.sll_ifindex = index as i32;
            // SAFETY: address is valid for reads of the supplied sockaddr_ll size.
            let rc = unsafe {
                libc::bind(
                    fd.as_raw_fd(),
                    (&address as *const libc::sockaddr_ll).cast(),
                    mem::size_of_val(&address) as libc::socklen_t,
                )
            };
            assert_eq!(rc, 0, "bind(AF_PACKET): {}", io::Error::last_os_error());
            Self(fd)
        }

        fn verify_next(&self, stack: &mut Stack, start: Instant, peer: IpEndpoint, payload: &[u8]) {
            let mut buffer = [0u8; 2048];
            loop {
                turn(stack, start);
                // SAFETY: buffer is valid for writes of its length.
                let len = unsafe {
                    libc::recv(
                        self.0.as_raw_fd(),
                        buffer.as_mut_ptr().cast(),
                        buffer.len(),
                        libc::MSG_DONTWAIT,
                    )
                };
                if len < 0 {
                    let error = io::Error::last_os_error();
                    match error.kind() {
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted => continue,
                        _ => panic!("UDP capture recv: {error}"),
                    }
                }
                let eth = EthernetFrame::new_checked(&buffer[..len as usize]).unwrap();
                let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
                if ip.src_addr().octets() != SWITCH_ADDR.octets() || ip.next_header() != IpProtocol::Udp {
                    continue;
                }
                assert!(ip.verify_checksum());
                assert_eq!(IpAddress::Ipv4(ip.dst_addr()), peer.addr);
                let udp = UdpPacket::new_checked(ip.payload()).unwrap();
                assert_eq!(udp.src_port(), PORT);
                assert_eq!(udp.dst_port(), peer.port);
                assert_eq!(udp.payload(), payload);
                assert_ne!(udp.checksum(), 0);
                assert!(udp.verify_checksum(&ip.src_addr().into(), &ip.dst_addr().into()));
                return;
            }
        }
    }

    fn set_kernel_address(iface: &CStr) {
        // SAFETY: socket takes no pointers; its result is checked before use.
        let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC, 0) };
        assert!(fd >= 0, "socket(AF_INET): {}", io::Error::last_os_error());
        // SAFETY: fd is a fresh descriptor with no other owner.
        let socket = unsafe { OwnedFd::from_raw_fd(fd) };
        for (request, addr) in [
            (libc::SIOCSIFADDR, KERNEL_ADDR),
            (libc::SIOCSIFNETMASK, Ipv4Addr::new(255, 255, 255, 0)),
        ] {
            // SAFETY: ifreq is plain data and zero is a valid initial value.
            let mut ifreq: libc::ifreq = unsafe { mem::zeroed() };
            let bytes = iface.to_bytes();
            assert!(bytes.len() < ifreq.ifr_name.len());
            for (dst, &src) in ifreq.ifr_name.iter_mut().zip(bytes) {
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
            // SAFETY: both structs are 16 bytes; this ioctl reads an IPv4 sockaddr.
            ifreq.ifr_ifru.ifru_addr =
                unsafe { mem::transmute::<libc::sockaddr_in, libc::sockaddr>(sin) };
            // SAFETY: both requests take a writable ifreq pointer.
            let rc = unsafe { libc::ioctl(socket.as_raw_fd(), request, &mut ifreq) };
            assert_eq!(rc, 0, "ioctl {request}: {}", io::Error::last_os_error());
        }
    }

    fn kernel_socket() -> UdpSocket {
        let socket = UdpSocket::bind((KERNEL_ADDR, 0)).unwrap();
        socket.set_nonblocking(true).unwrap();
        socket
    }

    fn switch_address() -> SocketAddr {
        (SWITCH_ADDR, PORT).into()
    }

    fn endpoint(address: SocketAddr) -> IpEndpoint {
        let SocketAddr::V4(address) = address else {
            panic!("expected an IPv4 socket");
        };
        let [a, b, c, d] = address.ip().octets();
        IpEndpoint::new(Ipv4Address::new(a, b, c, d).into(), address.port())
    }

    fn add_udp(stack: &mut Stack, tx_checksum: bool) -> UdpHandle {
        stack
            .add_udp(UdpConfig {
                port: PORT,
                local_addr: None,
                rx_queue: BURST,
                tx_checksum,
                broadcast: false,
            })
            .unwrap()
    }

    fn turn(stack: &mut Stack, start: Instant) {
        let elapsed = start.elapsed();
        assert!(elapsed < DEADLINE, "UDP exchange exceeded {DEADLINE:?}");
        let now = StackInstant::from_micros(i64::try_from(elapsed.as_micros()).unwrap());
        let result = stack.turn(now, BURST).unwrap();
        assert_eq!(result.rx_rejected, 0);
        std::thread::yield_now();
    }

    fn send_kernel(stack: &mut Stack, start: Instant, socket: &UdpSocket, payload: &[u8]) {
        loop {
            turn(stack, start);
            match socket.send_to(payload, switch_address()) {
                Ok(len) => {
                    assert_eq!(len, payload.len());
                    return;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => panic!("kernel send_to: {error}"),
            }
        }
    }

    fn recv_switch(stack: &mut Stack, start: Instant, handle: &UdpHandle) -> UdpDatagram {
        loop {
            turn(stack, start);
            if let Some(datagram) = stack.udp_mut(handle).recv() {
                return datagram;
            }
        }
    }

    fn send_switch(
        stack: &mut Stack,
        start: Instant,
        handle: &UdpHandle,
        to: Option<IpEndpoint>,
        payload: &[u8],
    ) {
        loop {
            turn(stack, start);
            match stack.udp_send(handle, to, payload) {
                Ok(()) => return,
                Err(UdpSendError::NeighborPending | UdpSendError::WouldBlock) => {}
                Err(error) => panic!("switch udp_send: {error:?}"),
            }
        }
    }

    fn recv_kernel(stack: &mut Stack, start: Instant, socket: &UdpSocket, payload: &[u8]) {
        let mut buffer = [0; 2048];
        loop {
            turn(stack, start);
            match socket.recv_from(&mut buffer) {
                Ok((len, src)) => {
                    assert_eq!(src, switch_address());
                    assert_eq!(&buffer[..len], payload);
                    return;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => panic!("kernel recv_from: {error}"),
            }
        }
    }

    fn assert_kernel_quiet(stack: &mut Stack, start: Instant, socket: &UdpSocket) {
        let until = Instant::now()
            .checked_add(QUIET)
            .expect("quiet deadline exceeds Instant");
        let mut buffer = [0; 2048];
        while Instant::now() < until {
            turn(stack, start);
            match socket.recv_from(&mut buffer) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                result => panic!("unexpected kernel receive: {result:?}"),
            }
        }
    }

    fn payloads() -> Vec<Vec<u8>> {
        let mut result = vec![vec![0x01], vec![0x02; 1472]];
        for sequence in 0u32..200 {
            let size = [4, 17, 64, 511, 1024, 1472][usize::try_from(sequence).unwrap() % 6];
            let mut payload = vec![u8::try_from(sequence).unwrap(); size];
            payload[..4].copy_from_slice(&sequence.to_be_bytes());
            result.push(payload);
        }
        result
    }

    #[switch_test_support::pinned_test]
    fn offload_kernel_to_switch_and_back() {
        with_eal(|eal| {
            for (tx_checksum, names) in [
                (true, Names {
                    vdev: c"net_tap_udpk_off_on",
                    iface: c"cdudp_off_on",
                    rx_pool: c"udpk_off_on_rx",
                    tx_pool: c"udpk_off_on_tx",
                    frame_pool: c"udpk_off_on_fr",
                }),
                (false, Names {
                    vdev: c"net_tap_udpk_off_no",
                    iface: c"cdudp_off_no",
                    rx_pool: c"udpk_off_no_rx",
                    tx_pool: c"udpk_off_no_tx",
                    frame_pool: c"udpk_off_no_fr",
                }),
            ] {
                let iface = names.iface;
                let offloads = Offloads {
                    rx_timestamp: false,
                    rx_checksum: true,
                    tx_tcp_checksum: true,
                    tx_udp_checksum: true,
                };
                with_stack_offloads(eal, names, offloads, |stack, start| {
                    let handle = add_udp(stack, tx_checksum);
                    let kernel = kernel_socket();
                    let peer = endpoint(kernel.local_addr().unwrap());
                    let payloads = payloads();
                    for payload in &payloads {
                        send_kernel(stack, start, &kernel, payload);
                        let datagram = recv_switch(stack, start, &handle);
                        assert_eq!(datagram.src(), peer);
                        assert_eq!(datagram.payload(), payload);
                        drop(datagram);
                    }
                    assert_eq!(stack.udp(&handle).rx_queued(), 0);
                    let capture = UdpCapture::bind(iface);
                    for payload in &payloads {
                        send_switch(stack, start, &handle, Some(peer), payload);
                        recv_kernel(stack, start, &kernel, payload);
                        capture.verify_next(stack, start, peer, payload);
                    }
                    assert_kernel_quiet(stack, start, &kernel);
                });
            }
        });
    }

    #[switch_test_support::pinned_test]
    fn connected_switch_socket_echo() {
        with_eal(|eal| {
            let names = Names {
                vdev: c"net_tap_udpk_echo",
                iface: c"cdudp_echo",
                rx_pool: c"udpk_echo_rx",
                tx_pool: c"udpk_echo_tx",
                frame_pool: c"udpk_echo_fr",
            };
            with_stack(eal, names, |stack, start| {
                let handle = add_udp(stack, true);
                let kernel = kernel_socket();
                let peer = endpoint(kernel.local_addr().unwrap());
                stack.udp_mut(&handle).connect(peer).unwrap();
                let payloads = payloads();
                for payload in &payloads {
                    send_kernel(stack, start, &kernel, payload);
                    let datagram = recv_switch(stack, start, &handle);
                    assert_eq!(datagram.src(), peer);
                    assert_eq!(datagram.payload(), payload);
                    send_switch(stack, start, &handle, None, datagram.payload());
                    drop(datagram);
                    recv_kernel(stack, start, &kernel, payload);
                }
                let other = kernel_socket();
                assert_ne!(other.local_addr().unwrap(), kernel.local_addr().unwrap());
                send_kernel(stack, start, &other, b"wrong peer");
                // The tap and the Stack keep arrival order: the peer's later datagram
                // arriving alone shows the wrong peer's was processed and dropped.
                send_kernel(stack, start, &kernel, b"marker");
                let datagram = recv_switch(stack, start, &handle);
                assert_eq!((datagram.src(), datagram.payload()), (peer, &b"marker"[..]));
                drop(datagram);
                assert!(stack.udp_mut(&handle).recv().is_none());
                assert_kernel_quiet(stack, start, &other);
                assert_kernel_quiet(stack, start, &kernel);
                assert_eq!(stack.udp(&handle).stats().rx_dropped_full, 0);
            });
        });
    }

    #[switch_test_support::pinned_test]
    fn closed_port_no_icmp() {
        with_eal(|eal| {
            let names = Names {
                vdev: c"net_tap_udpk_closed",
                iface: c"cdudp_closed",
                rx_pool: c"udpk_closed_rx",
                tx_pool: c"udpk_closed_tx",
                frame_pool: c"udpk_closed_fr",
            };
            with_stack(eal, names, |stack, start| {
                let handle = add_udp(stack, false);
                let kernel = kernel_socket();
                kernel.connect((SWITCH_ADDR, PORT + 1)).unwrap();
                let payload = b"closed port";
                loop {
                    turn(stack, start);
                    match kernel.send(payload) {
                        Ok(len) => {
                            assert_eq!(len, payload.len());
                            break;
                        }
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                        Err(error) => panic!("connected kernel send: {error}"),
                    }
                }
                // The tap and the Stack keep arrival order, and the kernel queues both
                // datagrams behind the same ARP resolution: the bound port receiving the
                // later one shows the closed-port datagram was processed first.
                send_kernel(stack, start, &kernel_socket(), b"marker");
                let datagram = recv_switch(stack, start, &handle);
                assert_eq!(datagram.payload(), b"marker");
                drop(datagram);
                assert_kernel_quiet(stack, start, &kernel);
            });
        });
    }

}

mod af_packet_timestamps {
    // net_af_packet supplies kernel receive timestamps through the real Port and
    // Stack UDP path. Needs root with CAP_NET_ADMIN and CAP_NET_RAW.

    use std::ffi::CString;
    use std::net::Ipv4Addr;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::process::Command;
    use std::time::{Duration, Instant};

    use switch_test_kit::{tap::ifindex, with_eal};
    use dpdk_smoltcp::smoltcp::phy::ChecksumCapabilities;
    use dpdk_smoltcp::smoltcp::time::Instant as StackInstant;
    use dpdk_smoltcp::smoltcp::wire::{
        EthernetAddress, EthernetFrame, EthernetProtocol, EthernetRepr, IpEndpoint, IpProtocol,
        Ipv4Address, Ipv4Cidr, Ipv4Packet, Ipv4Repr, UdpPacket, UdpRepr,
    };
    use dpdk_smoltcp::{
        Offloads, Port, PortConfig, Stack, StackConfig, UdpConfig, DEFAULT_NEIGHBOR_CAPACITY,
    };
    use switch_buffer::PoolConfig;
    use switch_dpdk_sys::{
        rte_eth_dev_get_port_by_name, rte_vdev_init, rte_vdev_uninit, RTE_PKTMBUF_HEADROOM,
    };

    const PORT: u16 = 1234;
    const PEER_PORT: u16 = 4321;
    const SWITCH_MAC: EthernetAddress = EthernetAddress([0x02, 0, 0, 0, 0, 0x01]);
    const BURST: usize = 8;
    const DEADLINE: Duration = Duration::from_secs(10);

    fn ip(args: &[&str]) {
        let output = Command::new("ip").args(args).output().expect("ip");
        assert!(
            output.status.success(),
            "ip {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    struct VethPair {
        iface: String,
        peer: String,
    }

    impl VethPair {
        fn new(pid: u32, peer_ip: Ipv4Addr) -> Self {
            let iface = format!("cdafp{pid}a");
            let peer = format!("cdafp{pid}b");
            ip(&["link", "add", &iface, "type", "veth", "peer", "name", &peer]);
            let pair = Self { iface, peer };
            ip(&["link", "set", "dev", &pair.iface, "up"]);
            ip(&["link", "set", "dev", &pair.peer, "up"]);
            ip(&[
                "address",
                "add",
                &format!("{peer_ip}/30"),
                "dev",
                &pair.peer,
            ]);
            pair
        }
    }

    impl Drop for VethPair {
        fn drop(&mut self) {
            let output = Command::new("ip")
                .args(["link", "delete", "dev", &self.iface])
                .output();
            if !std::thread::panicking() {
                let output = output.expect("ip link delete");
                assert!(
                    output.status.success(),
                    "ip link delete {}: {}",
                    self.iface,
                    String::from_utf8_lossy(&output.stderr)
                );
            }
        }
    }

    struct AfPacketVdev {
        name: CString,
        port_id: u16,
        closed: bool,
    }

    impl AfPacketVdev {
        fn new(pid: u32, iface: &str) -> Self {
            let name = CString::new(format!("net_af_packet{pid}")).unwrap();
            let args = CString::new(format!("iface={iface}")).unwrap();
            // SAFETY: both C strings are valid for the call; EAL is initialized.
            let rc = unsafe { rte_vdev_init(name.as_ptr(), args.as_ptr()) };
            assert_eq!(
                rc, 0,
                "rte_vdev_init failed for net_af_packet PMD (rc={rc}); ensure the af_packet PMD is installed and loadable"
            );
            let mut vdev = Self {
                name,
                port_id: u16::MAX,
                closed: false,
            };
            // SAFETY: the name is valid and port_id is writable for the call.
            assert_eq!(
                unsafe { rte_eth_dev_get_port_by_name(vdev.name.as_ptr(), &mut vdev.port_id) },
                0
            );
            vdev
        }

        fn close(mut self) {
            // SAFETY: the Port has closed, and this thread owns the vdev.
            assert_eq!(unsafe { rte_vdev_uninit(self.name.as_ptr()) }, 0);
            self.closed = true;
        }
    }

    impl Drop for AfPacketVdev {
        fn drop(&mut self) {
            if !self.closed {
                // SAFETY: declared before its Port, so the Port drops first.
                unsafe { rte_vdev_uninit(self.name.as_ptr()) };
                if !std::thread::panicking() {
                    panic!("net_af_packet vdev dropped without close");
                }
            }
        }
    }

    fn realtime_ns() -> u64 {
        let mut time = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: time is valid for writes of one timespec.
        assert_eq!(
            unsafe { libc::clock_gettime(libc::CLOCK_REALTIME, &mut time) },
            0,
            "clock_gettime(CLOCK_REALTIME): {}",
            std::io::Error::last_os_error()
        );
        u64::try_from(time.tv_sec)
            .unwrap()
            .checked_mul(1_000_000_000)
            .and_then(|seconds| seconds.checked_add(u64::try_from(time.tv_nsec).unwrap()))
            .unwrap()
    }

    fn peer_socket(iface: &str) -> OwnedFd {
        let iface = CString::new(iface).unwrap();
        let index = ifindex(&iface);
        assert_ne!(index, 0);
        let protocol = (libc::ETH_P_IP as u16).to_be();
        // SAFETY: socket takes no pointers; its result is checked before use.
        let raw = unsafe { libc::socket(libc::AF_PACKET, libc::SOCK_RAW | libc::SOCK_CLOEXEC, 0) };
        assert!(
            raw >= 0,
            "socket(AF_PACKET): {}",
            std::io::Error::last_os_error()
        );
        // SAFETY: raw is a fresh descriptor owned by nothing else.
        let socket = unsafe { OwnedFd::from_raw_fd(raw) };
        // SAFETY: sockaddr_ll is plain data; zero is a valid initial value.
        let mut address: libc::sockaddr_ll = unsafe { std::mem::zeroed() };
        address.sll_family = libc::AF_PACKET as u16;
        address.sll_protocol = protocol;
        address.sll_ifindex = i32::try_from(index).unwrap();
        // SAFETY: address is valid for reads of the supplied sockaddr_ll size.
        assert_eq!(
            unsafe {
                libc::bind(
                    socket.as_raw_fd(),
                    (&address as *const libc::sockaddr_ll).cast(),
                    std::mem::size_of_val(&address) as libc::socklen_t,
                )
            },
            0,
            "bind(AF_PACKET): {}",
            std::io::Error::last_os_error()
        );
        socket
    }

    fn udp_frame(src: Ipv4Address, dst: Ipv4Address, payload: &[u8]) -> Vec<u8> {
        let caps = ChecksumCapabilities::default();
        let eth = EthernetRepr {
            src_addr: EthernetAddress([0x02, 0, 0, 0, 0, 0x02]),
            dst_addr: SWITCH_MAC,
            ethertype: EthernetProtocol::Ipv4,
        };
        let udp = UdpRepr {
            src_port: PEER_PORT,
            dst_port: PORT,
        };
        let ip = Ipv4Repr {
            src_addr: src,
            dst_addr: dst,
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
            &src.into(),
            &dst.into(),
            payload.len(),
            |buffer| buffer.copy_from_slice(payload),
            &caps,
        );
        bytes
    }

    #[switch_test_support::pinned_test]
    fn af_packet_hardware_mode_opens_and_stamps() {
        with_eal(|eal| {
            let pid = std::process::id();
            let subnet = u16::try_from(pid % 16_384).unwrap();
            let third = (subnet / 64) as u8;
            let fourth = ((subnet % 64) * 4) as u8;
            let switch_ip = Ipv4Address::new(198, 19, third, fourth + 1);
            let peer_ip = Ipv4Addr::new(198, 19, third, fourth + 2);
            let pair = VethPair::new(pid, peer_ip);
            let vdev = AfPacketVdev::new(pid, &pair.iface);
            let rx_pool = CString::new(format!("afp{pid}_rx")).unwrap();
            let tx_pool = CString::new(format!("afp{pid}_tx")).unwrap();
            let frame_pool = CString::new(format!("afp{pid}_fr")).unwrap();
            let pool = |name| PoolConfig {
                name,
                count: 63,
                cache_size: 8,
                data_room_size: RTE_PKTMBUF_HEADROOM as u16 + 2048,
                socket_id: -1,
            };
            let config = PortConfig {
                port_id: vdev.port_id,
                mtu: 1500,
                rx_descriptors: 16,
                tx_descriptors: 16,
                rx_burst: BURST as u16,
                tx_burst: BURST as u16,
                queue_socket: -1,
                // At least rx_reserve(16, BURST, BURST, 8).
                rx_pool: PoolConfig { count: 127, ..pool(rx_pool.as_c_str()) },
                tx_pool: pool(tx_pool.as_c_str()),
                frame_pool: pool(frame_pool.as_c_str()),
                offloads: Offloads {
                    rx_timestamp: true,
                    ..Offloads::default()
                },
            };
            // SAFETY: this thread exclusively owns the fresh vdev. net_af_packet
            // supplies direct, single-segment mbufs and closes before the veth pair.
            let port = unsafe { Port::open(eal, config) }.unwrap();
            let config = StackConfig {
                ethernet: SWITCH_MAC,
                ipv4: Ipv4Cidr::new(switch_ip, 30),
                gateway: None,
                paths: &[],
                owned_ipv4: &[],
                random_seed: 1,
                neighbor_capacity: DEFAULT_NEIGHBOR_CAPACITY,
                max_sockets: 1,
                max_udp_sockets: 1,
                rx_staging: BURST,
                tx_pending: BURST,
            };
            let mut stack = Stack::new(port, config, StackInstant::ZERO)
                .map_err(|(_, error)| error)
                .unwrap();
            let handle = stack
                .add_udp(UdpConfig {
                    port: PORT,
                    local_addr: None,
                    rx_queue: 5,
                    tx_checksum: true,
                    broadcast: false,
                })
                .unwrap();
            let kernel = peer_socket(&pair.peer);
            let peer = IpEndpoint::new(peer_ip.into(), PEER_PORT);
            let frames: Vec<_> = (0..5u8)
                .map(|index| udp_frame(peer_ip, switch_ip, &[index]))
                .collect();
            let start = Instant::now();
            let before = realtime_ns();
            for frame in &frames {
                // SAFETY: frame is valid for reads of its length.
                let sent = unsafe {
                    libc::send(
                        kernel.as_raw_fd(),
                        frame.as_ptr().cast(),
                        frame.len(),
                        libc::MSG_DONTWAIT,
                    )
                };
                assert_eq!(
                    sent,
                    frame.len() as isize,
                    "send(AF_PACKET): {}",
                    std::io::Error::last_os_error()
                );
            }
            let mut stamps = Vec::with_capacity(5);
            while stamps.len() < 5 {
                let elapsed = start.elapsed();
                assert!(
                    elapsed < DEADLINE,
                    "received only {} of 5 UDP datagrams",
                    stamps.len()
                );
                let now = StackInstant::from_micros(i64::try_from(elapsed.as_micros()).unwrap());
                let turn = stack.turn(now, BURST).unwrap();
                assert_eq!(turn.rx_rejected, 0);
                while let Some(datagram) = stack.udp_mut(&handle).recv() {
                    assert_eq!(datagram.src(), peer);
                    assert_eq!(datagram.payload(), [stamps.len() as u8]);
                    stamps.push(datagram.rx_timestamp());
                }
                if stamps.len() < 5 {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            let after = realtime_ns();
            assert_eq!(stamps.len(), 5);
            for &stamp in &stamps {
                assert_ne!(
                    stamp, 0,
                    "net_af_packet delivered a UDP datagram without a timestamp"
                );
                assert!(
                    (before..=after).contains(&stamp),
                    "timestamp {stamp} outside CLOCK_REALTIME interval {before}..={after}"
                );
            }
            // Stamp order is not checked: the kernel stamps a frame before it claims the ring slot,
            // so two CPUs delivering veth frames at once can put a later stamp into the ring first.
            drop(kernel);
            stack.into_port().try_close().unwrap();
            vdev.close();
            drop(pair);
        });
    }
}
