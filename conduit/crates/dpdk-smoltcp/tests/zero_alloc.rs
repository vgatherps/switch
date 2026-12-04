//! Steady-state zero-allocation hot-path verification gate.
//!
//! Installs a counting `#[global_allocator]` wrapping `std::alloc::System`, warms up
//! a connected TCP + UDP pair on real DPDK `Stack`s (including `TcpTemplate`,
//! `UdpTemplate`, readiness keys, and mempool caches), then drives steady-state
//! bidirectional RX/TX turns and asserts **0 heap allocations**.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use dpdk_smoltcp::smoltcp::time::Duration;
use dpdk_smoltcp::smoltcp::wire::IpEndpoint;
use dpdk_smoltcp::{frame_reserve, ReadySide, StackConfig, UdpConfig};
use switch_test_kit::pair::{self, establish_sized, Pair, Side};
use switch_test_kit::with_eal;

struct CountingAlloc;

static COUNTING: AtomicBool = AtomicBool::new(false);
static ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);
static REALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        }
        System.alloc(layout)
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        }
        System.alloc_zeroed(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            REALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        }
        System.realloc(ptr, layout, new_size)
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

struct CountGuard;

impl CountGuard {
    fn start() -> Self {
        ALLOC_COUNT.store(0, Ordering::SeqCst);
        REALLOC_COUNT.store(0, Ordering::SeqCst);
        COUNTING.store(true, Ordering::SeqCst);
        Self
    }

    fn finish(self) -> (usize, usize) {
        COUNTING.store(false, Ordering::SeqCst);
        let allocs = ALLOC_COUNT.load(Ordering::SeqCst);
        let reallocs = REALLOC_COUNT.load(Ordering::SeqCst);
        std::mem::forget(self);
        (allocs, reallocs)
    }
}

impl Drop for CountGuard {
    fn drop(&mut self) {
        COUNTING.store(false, Ordering::SeqCst);
    }
}

const SMALL: usize = 8 * (1500 - 52);
const UDP_PORT: u16 = 4567;
const STEADY_ROUNDS: usize = 64;

#[switch_test_support::pinned_test]
fn steady_state_tcp_and_udp_hot_path_makes_zero_heap_allocations() {
    with_eal(|eal| {
        let configs = [Side::A, Side::B].map(|side| StackConfig {
            max_udp_sockets: 2,
            ..pair::config(side)
        });
        let mut pair = Pair::with_ports(eal, ["zalloca", "zallocb"], configs, pair::T0, 16, |side, port| {
            port.rx_pool.count = 255;
            port.frame_pool.count = pair::pool_count(
                frame_reserve(port.tx_descriptors, configs[side.index()].tx_pending),
                pair::windows(port.mtu, [SMALL]) + 64,
            );
        });

        // 1. Establish TCP pair with immediate ACKs and warm up TcpTemplate + queues.
        let ([tcp_a, tcp_b], _) = establish_sized(&mut pair, Side::A, SMALL);
        pair.a.tcp_mut(&tcp_a).set_ack_delay(None);
        pair.b.tcp_mut(&tcp_b).set_ack_delay(None);
        let tcp_key_a = pair.a.tcp_ready_key(&tcp_a);
        let tcp_key_b = pair.b.tcp_ready_key(&tcp_b);

        // 2. Add UDP pair and warm up ARP + UdpTemplate.
        let udp_cfg = UdpConfig {
            port: UDP_PORT,
            local_addr: None,
            rx_queue: 16,
            tx_checksum: true,
            broadcast: false,
        };
        let udp_a = pair.a.add_udp(udp_cfg).unwrap();
        let udp_b = pair.b.add_udp(udp_cfg).unwrap();
        let udp_key_a = pair.a.udp_ready_key(&udp_a);
        let udp_key_b = pair.b.udp_ready_key(&udp_b);
        let to_b = Some(IpEndpoint::new(Side::B.ip().into(), UDP_PORT));
        let to_a = Some(IpEndpoint::new(Side::A.ip().into(), UDP_PORT));

        for _ in 0..4 {
            let _ = pair.a.udp_send(&udp_a, to_b, b"warm-udp");
            let _ = pair.b.udp_send(&udp_b, to_a, b"warm-udp");
            pair.round(|_, _| {});
            while pair.a.udp_mut(&udp_a).recv().is_some() {}
            while pair.b.udp_mut(&udp_b).recv().is_some() {}
        }

        // Warm up bidirectional TCP frames + readiness keys.
        for _ in 0..4 {
            let mut fa = pair.a.tx_frame().unwrap();
            fa.as_mut()[..64].fill(0xAA);
            fa.truncate(64);
            pair.a.tcp_send_frame(&tcp_a, fa.freeze()).unwrap();

            let mut fb = pair.b.tx_frame().unwrap();
            fb.as_mut()[..64].fill(0xBB);
            fb.truncate(64);
            pair.b.tcp_send_frame(&tcp_b, fb.freeze()).unwrap();

            pair.a.arm_tcp(tcp_key_a, ReadySide::Rx, 1);
            pair.a.arm_tcp(tcp_key_a, ReadySide::Tx, 2);
            pair.b.arm_tcp(tcp_key_b, ReadySide::Rx, 3);
            pair.b.arm_tcp(tcp_key_b, ReadySide::Tx, 4);
            pair.a.arm_udp(udp_key_a, 5);
            pair.b.arm_udp(udp_key_b, 6);

            for _ in 0..3 {
                pair.round(|_, _| {});
            }
            while pair.a.tcp_mut(&tcp_a).recv().unwrap().is_some() {}
            while pair.b.tcp_mut(&tcp_b).recv().unwrap().is_some() {}
            while pair.a.pop_fired().is_some() {}
            while pair.b.pop_fired().is_some() {}
        }
        assert_eq!(pair.a.tcp(&tcp_a).send_queue(), 0);
        assert_eq!(pair.b.tcp(&tcp_b).send_queue(), 0);
        // Verify UDP warmup succeeded without NeighborPending.
        let mut probe = pair.a.tx_frame().unwrap();
        probe.as_mut()[..16].fill(0x11);
        probe.truncate(16);
        match pair.a.udp_send_frame(&udp_a, to_b, probe.freeze()) {
            Ok(()) => {}
            Err((_, e)) => panic!("UDP not warmed up: {e:?}"),
        }
        pair.round(|_, _| {});
        assert!(pair.b.udp_mut(&udp_b).recv().is_some());
        while pair.a.udp_mut(&udp_a).recv().is_some() {}
        while pair.b.udp_mut(&udp_b).recv().is_some() {}
        while pair.a.pop_fired().is_some() {}
        while pair.b.pop_fired().is_some() {}

        // 3. Steady-state hot-path measurement: 0 heap allocations allowed!
        let mut tcp_rx_a = 0usize;
        let mut tcp_rx_b = 0usize;
        let mut udp_rx_a = 0usize;
        let mut udp_rx_b = 0usize;

        let guard = CountGuard::start();
        for i in 0..STEADY_ROUNDS {
            let tag = (i & 0xff) as u8;

            pair.a.arm_tcp(tcp_key_a, ReadySide::Rx, 10);
            pair.a.arm_tcp(tcp_key_a, ReadySide::Tx, 11);
            pair.a.arm_udp(udp_key_a, 12);
            pair.b.arm_tcp(tcp_key_b, ReadySide::Rx, 20);
            pair.b.arm_tcp(tcp_key_b, ReadySide::Tx, 21);
            pair.b.arm_udp(udp_key_b, 22);

            // Zero-copy TCP frame A -> B and B -> A.
            let mut ta = pair.a.tx_frame().unwrap();
            ta.as_mut()[..128].fill(tag);
            ta.truncate(128);
            pair.a.tcp_send_frame(&tcp_a, ta.freeze()).unwrap();

            let mut tb = pair.b.tx_frame().unwrap();
            tb.as_mut()[..128].fill(tag ^ 0x55);
            tb.truncate(128);
            pair.b.tcp_send_frame(&tcp_b, tb.freeze()).unwrap();

            // Zero-copy UDP frame A -> B and B -> A.
            let mut ua = pair.a.tx_frame().unwrap();
            ua.as_mut()[..48].fill(tag);
            ua.truncate(48);
            if pair.a.udp_send_frame(&udp_a, to_b, ua.freeze()).is_err() {
                panic!("unexpected UDP send error on A");
            }

            let mut ub = pair.b.tx_frame().unwrap();
            ub.as_mut()[..48].fill(tag ^ 0xAA);
            ub.truncate(48);
            if pair.b.udp_send_frame(&udp_b, to_a, ub.freeze()).is_err() {
                panic!("unexpected UDP send error on B");
            }

            // Advance 10 us per turn (sub-ms datacenter pace) and drive both directions + ACKs.
            let t1 = pair.now() + Duration::from_micros(10);
            pair.round_at(t1, |_, _| {});
            let t2 = pair.now() + Duration::from_micros(10);
            pair.round_at(t2, |_, _| {});

            while let Some(frame) = pair.a.tcp_mut(&tcp_a).recv().unwrap() {
                tcp_rx_a += frame.payload().len();
            }
            while let Some(frame) = pair.b.tcp_mut(&tcp_b).recv().unwrap() {
                tcp_rx_b += frame.payload().len();
            }
            while let Some(dgram) = pair.a.udp_mut(&udp_a).recv() {
                udp_rx_a += dgram.payload().len();
            }
            while let Some(dgram) = pair.b.udp_mut(&udp_b).recv() {
                udp_rx_b += dgram.payload().len();
            }
            while pair.a.pop_fired().is_some() {}
            while pair.b.pop_fired().is_some() {}
        }
        let (allocs, reallocs) = guard.finish();

        assert_eq!(
            (allocs, reallocs),
            (0, 0),
            "steady-state TCP+UDP hot path performed heap allocations: alloc={allocs}, realloc={reallocs}"
        );
        assert_eq!(tcp_rx_a, STEADY_ROUNDS * 128);
        assert_eq!(tcp_rx_b, STEADY_ROUNDS * 128);
        assert_eq!(udp_rx_a, STEADY_ROUNDS * 48);
        assert_eq!(udp_rx_b, STEADY_ROUNDS * 48);
        assert_eq!(pair.a.tcp(&tcp_a).retransmits(), 0);
        assert_eq!(pair.b.tcp(&tcp_b).retransmits(), 0);

        drop((tcp_a, tcp_b, udp_a, udp_b));
        assert_eq!(pair.close(), 0);
    });
}
