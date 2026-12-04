//! Consolidated happy-path integration test for `switch_open::open`.
//!
//! One EAL cold-boot exercises auto offloads, gateway ARP resolution, caller clock
//! monotonicity, per-destination path MTU caps, `owned_ipv4` ARP replies, and primary-IP ARP.

mod common;

use std::ffi::CString;
use std::net::UdpSocket;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::process::Command;
use std::str::FromStr;
use std::thread;
use std::time::{Duration as WallDuration, Instant as WallInstant};

use dpdk_smoltcp::smoltcp::time::{Duration, Instant};
use dpdk_smoltcp::smoltcp::wire::{EthernetAddress, IpEndpoint, Ipv4Address};
use dpdk_smoltcp::{Offloads, StackError, UdpConfig, UdpSendError};
use switch_netconf::PathRule;
use switch_open::open;

const IFACE: &str = "cdopen_ok";
const PEER_MAC: [u8; 6] = [0x02, 0, 0, 0, 0, 0x09];
const OWNED: &str = "192.0.2.50";
const UNOWNED: &str = "192.0.2.51";

fn ip(args: &[&str]) -> String {
    let output = Command::new("ip").args(args).output().unwrap();
    assert!(
        output.status.success(),
        "ip {}: {}",
        args.join(" "),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn neighbour(addr: &str) -> String {
    ip(&["neigh", "show", "to", addr, "dev", IFACE])
}

fn kernel_mac(iface: &str) -> EthernetAddress {
    let address = std::fs::read_to_string(format!("/sys/class/net/{iface}/address")).unwrap();
    EthernetAddress::from_str(address.trim()).unwrap()
}

struct KernelSide(OwnedFd);

impl KernelSide {
    fn bind(iface: &str) -> Self {
        let iface = CString::new(iface).unwrap();
        // SAFETY: `iface` is a live NUL-terminated interface name.
        let index = unsafe { libc::if_nametoindex(iface.as_ptr()) };
        assert_ne!(index, 0, "tap interface {iface:?} does not exist");
        let protocol = (libc::ETH_P_ALL as u16).to_be();
        // SAFETY: plain socket call; checked before ownership transfer.
        let raw = unsafe {
            libc::socket(
                libc::AF_PACKET,
                libc::SOCK_RAW | libc::SOCK_CLOEXEC,
                i32::from(protocol),
            )
        };
        assert!(raw >= 0, "socket: {}", std::io::Error::last_os_error());
        // SAFETY: `raw` is a fresh descriptor owned here.
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        let mut address: libc::sockaddr_ll = unsafe { std::mem::zeroed() };
        address.sll_family = libc::AF_PACKET as u16;
        address.sll_protocol = protocol;
        address.sll_ifindex = index as i32;
        let rc = unsafe {
            libc::bind(
                fd.as_raw_fd(),
                (&address as *const libc::sockaddr_ll).cast(),
                std::mem::size_of::<libc::sockaddr_ll>() as libc::socklen_t,
            )
        };
        assert_eq!(rc, 0, "bind: {}", std::io::Error::last_os_error());
        Self(fd)
    }

    fn send(&self, frame: &[u8]) {
        let sent = unsafe { libc::send(self.0.as_raw_fd(), frame.as_ptr().cast(), frame.len(), 0) };
        assert_eq!(sent, frame.len() as isize);
    }

    fn receive_arp_reply(&self, stack_mac: [u8; 6]) -> bool {
        let mut frame = [0u8; 2048];
        loop {
            let mut from: libc::sockaddr_ll = unsafe { std::mem::zeroed() };
            let mut from_len = std::mem::size_of::<libc::sockaddr_ll>() as libc::socklen_t;
            let len = unsafe {
                libc::recvfrom(
                    self.0.as_raw_fd(),
                    frame.as_mut_ptr().cast(),
                    frame.len(),
                    libc::MSG_DONTWAIT,
                    (&mut from as *mut libc::sockaddr_ll).cast(),
                    &mut from_len,
                )
            };
            if len < 0 {
                let error = std::io::Error::last_os_error();
                return match error.kind() {
                    std::io::ErrorKind::WouldBlock => false,
                    std::io::ErrorKind::Interrupted => continue,
                    _ => panic!("recvfrom: {error}"),
                };
            }
            let bytes = &frame[..len as usize];
            if from.sll_pkttype != libc::PACKET_OUTGOING
                && bytes.len() >= 42
                && bytes[0..6] == PEER_MAC
                && bytes[6..12] == stack_mac
                && bytes[12..14] == [0x08, 0x06]
                && bytes[20..22] == [0, 2]
                && bytes[22..28] == stack_mac
                && bytes[28..32] == [192, 0, 2, 2]
                && bytes[32..38] == PEER_MAC
                && bytes[38..42] == [192, 0, 2, 99]
            {
                return true;
            }
        }
    }
}

fn arp_request() -> [u8; 42] {
    let mut frame = [0u8; 42];
    frame[0..6].fill(0xff);
    frame[6..12].copy_from_slice(&PEER_MAC);
    frame[12..14].copy_from_slice(&[0x08, 0x06]);
    frame[14..22].copy_from_slice(&[0, 1, 0x08, 0, 6, 4, 0, 1]);
    frame[22..28].copy_from_slice(&PEER_MAC);
    frame[28..32].copy_from_slice(&[192, 0, 2, 99]);
    frame[38..42].copy_from_slice(&[192, 0, 2, 2]);
    frame
}

#[switch_test_support::pinned_test]
fn open_tap_happy_path_auto_gateway_clock_paths_owned_and_arp() {
    let mut config =
        common::config_with_gateway("net_tap_open_ok", IFACE, r#""auto""#, false, r#""192.0.2.1""#);
    config.paths = vec![PathRule {
        prefix: "192.0.2.3/32".parse().unwrap(),
        mtu: 1400,
        why: "test path".to_owned(),
    }];
    config.owned_ipv4 = vec![format!("{OWNED}/32").parse().unwrap()];
    let mut sizing = common::sizing();
    sizing.max_udp_sockets = 1;

    let setup = thread::spawn(|| {
        let name = CString::new(IFACE).unwrap();
        let deadline = WallInstant::now() + WallDuration::from_secs(2);
        while unsafe { libc::if_nametoindex(name.as_ptr()) } == 0 {
            assert!(
                WallInstant::now() < deadline,
                "tap interface {IFACE} was not created"
            );
            thread::sleep(WallDuration::from_millis(1));
        }
        ip(&["link", "set", "dev", IFACE, "up"]);
        ip(&["address", "add", "192.0.2.1/24", "dev", IFACE]);
    });

    // Clock starts at 1000 ms so we can also test backwards-time rejection.
    let started = WallInstant::now();
    let clock = || {
        Instant::from_micros(
            1_000_000 + i64::try_from(started.elapsed().as_micros()).unwrap(),
        )
    };
    // SAFETY: EAL creates this private net_tap vdev; this worker owns it and its packets.
    let mut opened = unsafe { open(&config, &sizing, None, &mut || clock()) }.unwrap();
    setup.join().unwrap();

    // 1. Auto offloads and device report.
    assert_eq!(opened.report.device.driver_name, "net_tap");
    assert!(opened.report.link.up);
    assert_eq!(opened.report.offloads.offloads, Offloads::default());
    let report = opened.report.to_string();
    assert!(report.contains("unknown driver net_tap"), "{report}");

    // 2. Gateway resolution.
    let expected_gw_mac = kernel_mac(IFACE);
    let Some((gateway, mac, waited)) = opened.report.gateway else {
        panic!("gateway was not reported");
    };
    assert_eq!(gateway, Ipv4Address::new(192, 0, 2, 1));
    assert_eq!(mac, expected_gw_mac);
    assert!(waited < Duration::from_secs(3));
    assert!(report.ends_with(&format!(
        "\ngateway: {gateway} at {mac} after {} ms",
        waited.total_millis()
    )));

    // 3. Caller clock continuity.
    match opened.stack.turn(Instant::from_millis(500), 32) {
        Err(StackError::TimeWentBackwards { last, now }) => {
            assert!(last >= Instant::from_millis(1000));
            assert_eq!(now, Instant::from_millis(500));
        }
        other => panic!("unexpected result: {other:?}"),
    }
    opened.stack.turn(clock(), 32).unwrap();

    // 4. Per-destination path MTU cap.
    let handle = opened
        .stack
        .add_udp(UdpConfig {
            port: 12345,
            local_addr: None,
            rx_queue: 1,
            tx_checksum: true,
            broadcast: false,
        })
        .unwrap();
    let capped = IpEndpoint::new("192.0.2.3".parse().unwrap(), 12346);
    assert_eq!(
        opened.stack.udp_send(&handle, Some(capped), &[0; 1372]),
        Err(UdpSendError::NeighborPending),
    );
    assert_eq!(
        opened.stack.udp_send(&handle, Some(capped), &[0; 1373]),
        Err(UdpSendError::TooLarge),
    );
    let uncapped = IpEndpoint::new("192.0.2.4".parse().unwrap(), 12346);
    assert_eq!(
        opened.stack.udp_send(&handle, Some(uncapped), &[0; 1472]),
        Err(UdpSendError::NeighborPending),
    );
    opened.stack.remove_udp(handle);

    // 5. `owned_ipv4` ARP replies (answers OWNED, ignores UNOWNED).
    let socket = UdpSocket::bind("192.0.2.1:0").unwrap();
    for addr in [OWNED, UNOWNED] {
        socket.send_to(b"x", (addr, 9)).unwrap();
    }
    let deadline = WallInstant::now() + WallDuration::from_secs(3);
    while !neighbour(OWNED).contains("lladdr") {
        assert!(
            WallInstant::now() < deadline,
            "{OWNED} unresolved: {}",
            neighbour(OWNED)
        );
        opened.stack.turn(clock(), 32).unwrap();
        thread::sleep(WallDuration::from_millis(1));
    }
    assert!(
        neighbour(OWNED).contains("lladdr 02:00:00:00:00:fe"),
        "{}",
        neighbour(OWNED)
    );
    let settle = WallInstant::now() + WallDuration::from_millis(100);
    while WallInstant::now() < settle {
        opened.stack.turn(clock(), 32).unwrap();
        thread::sleep(WallDuration::from_millis(1));
    }
    assert!(
        !neighbour(UNOWNED).contains("lladdr"),
        "{}",
        neighbour(UNOWNED)
    );

    // 6. Raw ARP request for primary IP.
    let kernel = KernelSide::bind(IFACE);
    kernel.send(&arp_request());
    let deadline = WallInstant::now() + WallDuration::from_secs(2);
    let mut replied = false;
    while WallInstant::now() < deadline {
        opened.stack.turn(clock(), 32).unwrap();
        if kernel.receive_arp_reply(opened.report.device.mac) {
            replied = true;
            break;
        }
        thread::sleep(WallDuration::from_millis(1));
    }
    assert!(replied, "Stack did not answer the kernel-side ARP request");

    opened.stack.into_port().try_close().unwrap();
}
