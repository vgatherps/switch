use super::*;
use crate::eal::with_test_eal;
use std::cell::{Cell, RefCell};
use std::ffi::{c_void, CString};
use std::ptr::NonNull;
use switch_buffer::PoolManager;

#[derive(Clone, Copy, Default)]
pub(crate) struct Faults {
    tx_queue: u16,
    start_after_success: bool,
    stop_before_call: bool,
    close_after_success: bool,
    rxq_info_code: Option<i32>,
    rxq_info_scattered_rx: Option<u8>,
    /// Offer at most this many packets to the real PMD.
    pub(crate) tx_accept_limit: Option<u16>,
    pub(crate) tx_prepare_limit: Option<u16>,
    /// Model a PMD that frees accepted packets inside TX burst: dequeue them
    /// from this ring, free them and overwrite the caller's pointer array.
    tx_free_ring: Option<NonNull<rte_ring>>,
    /// Model a PMD breaking its contract: report this many more packets than
    /// the real PMD accepted.
    tx_report_extra: u16,
    /// Model a NIC reclaiming sent mbufs in TX done cleanup: dequeue every
    /// packet from this ring, free it and return the count, instead of the
    /// real call (net_ring returns -ENOTSUP).
    cleanup_reclaim_ring: Option<NonNull<rte_ring>>,
    /// Return this code from TX done cleanup instead of the real call.
    cleanup_code: Option<i32>,
}

thread_local! {
    static FAULTS: Cell<Faults> = Cell::new(Faults::default());
    static STOP_CALLS: Cell<u32> = const { Cell::new(0) };
    static CLOSE_CALLS: Cell<u32> = const { Cell::new(0) };
    static TX_CALLS: Cell<u32> = const { Cell::new(0) };
    static PREPARE_CALLS: Cell<u32> = const { Cell::new(0) };
    static PREPARE_ARGS: Cell<(u16, u16, u16)> = const { Cell::new((0, 0, 0)) };
    static PREPARE_PACKETS: RefCell<Vec<Vec<usize>>> = const { RefCell::new(Vec::new()) };
    static RX_CALLS: Cell<u32> = const { Cell::new(0) };
    static TX_FREED: Cell<u32> = const { Cell::new(0) };
    static CLEANUP_CALLS: Cell<u32> = const { Cell::new(0) };
    static CLEANUP_RESULT: Cell<i32> = const { Cell::new(0) };
}

#[test]
fn device_info_advertised_maps_bits() {
    let info = |rx_capa, tx_capa| DeviceInfo {
        driver_name: "test".into(),
        rx_capa,
        tx_capa,
        min_mtu: 0,
        max_mtu: 0,
        max_rx_pktlen: 0,
        mac: [0; 6],
    };

    assert!(!info(
        RX_OFFLOAD_IPV4_CKSUM | RX_OFFLOAD_UDP_CKSUM,
        0,
    )
    .advertised()
    .rx_checksum);
    let advertised = info(
        RX_OFFLOAD_IPV4_CKSUM | RX_OFFLOAD_UDP_CKSUM | RX_OFFLOAD_TCP_CKSUM,
        TX_OFFLOAD_TCP_CKSUM,
    )
    .advertised();
    assert!(advertised.rx_checksum);
    assert!(advertised.tx_tcp_checksum);
    assert!(!advertised.tx_udp_checksum);
    let advertised = info(RX_OFFLOAD_TIMESTAMP, TX_OFFLOAD_UDP_CKSUM).advertised();
    assert!(advertised.rx_timestamp);
    assert!(!advertised.tx_tcp_checksum);
    assert!(advertised.tx_udp_checksum);
}

pub(crate) struct FaultGuard(Faults);

impl FaultGuard {
    pub(crate) fn new(faults: Faults) -> Self {
        Self(FAULTS.replace(faults))
    }
}

impl Drop for FaultGuard {
    fn drop(&mut self) {
        FAULTS.set(self.0);
    }
}

pub(super) fn tx_queue() -> u16 {
    FAULTS.get().tx_queue
}

pub(super) unsafe fn rx_queue_info_get(port: u16, queue: u16, info: *mut rte_eth_rxq_info) -> i32 {
    let faults = FAULTS.get();
    if let Some(code) = faults.rxq_info_code {
        code
    } else if let Some(scattered_rx) = faults.rxq_info_scattered_rx {
        (*info).scattered_rx = scattered_rx;
        0
    } else {
        rte_eth_rx_queue_info_get(port, queue, info)
    }
}

pub(super) unsafe fn start(port: u16) -> i32 {
    let result = rte_eth_dev_start(port);
    if result == 0 && FAULTS.get().start_after_success {
        -5
    } else {
        result
    }
}

pub(super) unsafe fn stop(port: u16) -> i32 {
    STOP_CALLS.set(STOP_CALLS.get() + 1);
    if FAULTS.get().stop_before_call {
        -5
    } else {
        rte_eth_dev_stop(port)
    }
}

pub(super) unsafe fn close(port: u16) -> i32 {
    CLOSE_CALLS.set(CLOSE_CALLS.get() + 1);
    let result = rte_eth_dev_close(port);
    if result == 0 && FAULTS.get().close_after_success {
        -5
    } else {
        result
    }
}

pub(super) unsafe fn eth_tx_burst(
    port: u16,
    queue: u16,
    packets: *mut *mut rte_mbuf,
    count: u16,
) -> u16 {
    TX_CALLS.set(TX_CALLS.get() + 1);
    let faults = FAULTS.get();
    let offered = faults.tx_accept_limit.map_or(count, |limit| count.min(limit));
    let accepted = dpdk_raw_eth_tx_burst(port, queue, packets, offered);
    if let Some(ring) = faults.tx_free_ring {
        // No assertions here: a panic inside the PMD call is not the model.
        let mut taken = [null_mut::<c_void>(); 16];
        let freed = dpdk_raw_ring_dequeue_burst(
            ring.as_ptr(),
            taken.as_mut_ptr(),
            u32::from(accepted),
            null_mut(),
        );
        for &packet in &taken[..freed as usize] {
            dpdk_raw_pktmbuf_free(packet.cast());
        }
        TX_FREED.set(TX_FREED.get() + freed);
        for slot in 0..usize::from(count) {
            *packets.add(slot) = NonNull::dangling().as_ptr();
        }
    }
    accepted + faults.tx_report_extra
}

pub(crate) unsafe fn eth_tx_prepare(
    port: u16,
    queue: u16,
    packets: *mut *mut rte_mbuf,
    count: u16,
) -> u16 {
    PREPARE_CALLS.set(PREPARE_CALLS.get() + 1);
    PREPARE_ARGS.set((port, queue, count));
    PREPARE_PACKETS.with_borrow_mut(|calls| {
        calls.push(
            (0..usize::from(count))
                .map(|index| *packets.add(index) as usize)
                .collect(),
        );
    });
    if let Some(limit) = FAULTS.get().tx_prepare_limit {
        count.min(limit)
    } else {
        dpdk_raw_eth_tx_prepare(port, queue, packets, count)
    }
}

pub(crate) fn prepare_calls() -> u32 {
    PREPARE_CALLS.get()
}

pub(crate) fn prepare_args() -> (u16, u16, u16) {
    PREPARE_ARGS.get()
}

pub(crate) fn prepare_packets() -> Vec<Vec<usize>> {
    PREPARE_PACKETS.with_borrow(Clone::clone)
}

pub(crate) fn enable_tx_tcp_checksum(port: &mut Port) {
    port.force_tx_tcp_checksum();
}

pub(crate) fn enable_tx_udp_checksum(port: &mut Port) {
    port.force_tx_udp_checksum();
}

pub(super) unsafe fn tx_done_cleanup(port: u16, queue: u16, free_cnt: u32) -> i32 {
    CLEANUP_CALLS.set(CLEANUP_CALLS.get() + 1);
    let faults = FAULTS.get();
    let result = if let Some(code) = faults.cleanup_code {
        code
    } else if let Some(ring) = faults.cleanup_reclaim_ring {
        let mut reclaimed = 0;
        loop {
            let mut taken = [null_mut::<c_void>(); 16];
            let count =
                dpdk_raw_ring_dequeue_burst(ring.as_ptr(), taken.as_mut_ptr(), 16, null_mut());
            for &packet in &taken[..count as usize] {
                dpdk_raw_pktmbuf_free(packet.cast());
            }
            if count == 0 {
                break reclaimed;
            }
            reclaimed += count as i32;
        }
    } else {
        rte_eth_tx_done_cleanup(port, queue, free_cnt)
    };
    CLEANUP_RESULT.set(result);
    result
}

pub(super) unsafe fn eth_rx_burst(
    port: u16,
    queue: u16,
    packets: *mut *mut rte_mbuf,
    count: u16,
) -> u16 {
    RX_CALLS.set(RX_CALLS.get() + 1);
    dpdk_raw_eth_rx_burst(port, queue, packets, count)
}

/// TX burst calls that reached the PMD seam so far on this thread.
pub(crate) fn tx_calls() -> u32 {
    TX_CALLS.get()
}

pub(crate) struct Fixture {
    port_id: u16,
    vdev: CString,
    rings: Vec<*mut rte_ring>,
    attached: bool,
    cleanup_attempted: bool,
}

impl Fixture {
    pub(crate) fn new() -> Self {
        let mut fixture = Self {
            port_id: u16::MAX,
            vdev: CString::new("net_ring_port_setup").unwrap(),
            rings: Vec::with_capacity(2),
            attached: false,
            cleanup_attempted: false,
        };
        for name in [c"port_setup_rx", c"port_setup_tx"] {
            let ring =
                unsafe { rte_ring_create(name.as_ptr(), 8, -1, RING_F_SP_ENQ | RING_F_SC_DEQ) };
            assert!(!ring.is_null());
            fixture.rings.push(ring);
        }
        let port = unsafe {
            rte_eth_from_rings(
                c"port_setup".as_ptr(),
                &fixture.rings[0],
                1,
                &fixture.rings[1],
                1,
                0,
            )
        };
        assert!(port >= 0);
        fixture.port_id = port as u16;
        fixture.attached = true;
        fixture
    }

    pub(crate) fn config(&self) -> PortConfig<'static> {
        Self::config_for_port(self.port_id)
    }

    pub(crate) fn config_for_port(port_id: u16) -> PortConfig<'static> {
        let pool = |name, room| PoolConfig {
            name,
            count: 63,
            cache_size: 8,
            data_room_size: RTE_PKTMBUF_HEADROOM as u16 + room,
            socket_id: -1,
        };
        PortConfig {
            port_id,
            mtu: 1500,
            rx_descriptors: 8,
            tx_descriptors: 16,
            rx_burst: 4,
            tx_burst: 4,
            queue_socket: -1,
            rx_pool: pool(c"port_pool_rx", 2048),
            tx_pool: pool(c"port_pool_tx", 1514),
            frame_pool: pool(c"port_pool_frame", 1514),
            offloads: Offloads::default(),
        }
    }

    fn drain(&self) {
        for &ring in &self.rings {
            let mut raw = [null_mut::<c_void>(); 16];
            loop {
                let count =
                    unsafe { dpdk_raw_ring_dequeue_burst(ring, raw.as_mut_ptr(), 16, null_mut()) };
                for &packet in &raw[..count as usize] {
                    unsafe { dpdk_raw_pktmbuf_free(packet.cast()) };
                }
                if count == 0 {
                    break;
                }
            }
        }
    }

    fn cleanup(&mut self) -> Result<(), i32> {
        if unsafe { rte_eth_dev_is_valid_port(self.port_id) } != 0 {
            let result = unsafe { rte_eth_dev_stop(self.port_id) };
            if result != 0 {
                return Err(result);
            }
            let result = unsafe { rte_eth_dev_close(self.port_id) };
            if result != 0 {
                return Err(result);
            }
        }
        if self.attached {
            let result = unsafe { rte_vdev_uninit(self.vdev.as_ptr()) };
            if result != 0 {
                return Err(result);
            }
            self.attached = false;
        }
        self.drain();
        for ring in self.rings.drain(..) {
            unsafe { rte_ring_free(ring) };
        }
        Ok(())
    }

    pub(crate) fn close(mut self) -> Result<(), i32> {
        self.cleanup_attempted = true;
        self.cleanup()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if !self.cleanup_attempted {
            self.cleanup_attempted = true;
            if let Err(error) = self.cleanup() {
                use std::io::Write;
                let _ = writeln!(
                    std::io::stderr(),
                    "Port fixture retained rings after cleanup error {error}"
                );
            }
        }
    }
}

pub(crate) fn assert_no_pools() {
    for name in [c"port_pool_rx", c"port_pool_tx", c"port_pool_frame"] {
        assert!(unsafe { rte_mempool_lookup(name.as_ptr()) }.is_null());
    }
}

#[switch_test_support::pinned_test]
fn real_open_start_close_reuses_all_names_and_reports_descriptors() {
    with_test_eal(|eal| {
        for _ in 0..3 {
            let fixture = Fixture::new();
            let port = unsafe { Port::open(eal, fixture.config()) }.unwrap();
            assert_eq!(port.descriptor_counts(), (8, 16));
            let mut conf: rte_eth_conf = unsafe { std::mem::zeroed() };
            assert_eq!(
                unsafe { rte_eth_dev_conf_get(fixture.port_id, &mut conf) },
                0
            );
            assert_eq!(conf.rxmode.mtu, 1500);
            assert_eq!((conf.rxmode.offloads, conf.txmode.offloads), (0, 0));
            for (pool, room) in [(&port.rx, 2048), (&port.tx, 1514)] {
                let packet = pool.alloc().unwrap();
                assert_eq!(packet.tailroom(), room);
                assert_eq!(packet.headroom(), RTE_PKTMBUF_HEADROOM as u16);
            }
            // Prove a real started queue using one valid software producer packet.
            let mut packet = port.tx.alloc_with_len(4).unwrap();
            packet.data_mut().copy_from_slice(b"real");
            let mut raw = [packet.into_raw().as_ptr()];
            assert_eq!(
                unsafe { dpdk_raw_eth_tx_burst(fixture.port_id, 0, raw.as_mut_ptr(), 1) },
                1
            );
            fixture.drain();
            port.try_close().unwrap();
            assert_eq!(unsafe { rte_eth_dev_is_valid_port(fixture.port_id) }, 0);
            assert_no_pools();
            fixture.close().unwrap();
        }
    });
}

#[switch_test_support::pinned_test]
fn preflight_failures_leave_the_caller_device_and_pool_names_untouched() {
    with_test_eal(|eal| {
        let fixture = Fixture::new();
        let baseline = fixture.config();
        let mut configs = [baseline; 10];
        configs[0].port_id = u16::MAX;
        configs[1].rx_descriptors = 0;
        configs[2].tx_descriptors = 0;
        configs[3].mtu = 1;
        configs[4].rx_pool.data_room_size -= 1;
        configs[5].tx_pool.data_room_size -= 1;
        configs[6].mtu = u16::MAX;
        configs[7].tx_burst = 0;
        configs[8].rx_burst = 0;
        configs[9].frame_pool.data_room_size -= 1;
        for config in configs {
            let error = unsafe { Port::open(eal, config) }.unwrap_err();
            assert!(error.retained.is_none());
            assert!(error.rollback_error.is_none());
            assert_eq!(unsafe { rte_eth_dev_is_valid_port(fixture.port_id) }, 1);
            assert_eq!(
                unsafe { rte_eth_dev_start(fixture.port_id) },
                -(EINVAL as i32)
            );
            assert_no_pools();
        }
        let port = unsafe { Port::open(eal, baseline) }.unwrap();
        port.try_close().unwrap();
    });
}

#[switch_test_support::pinned_test]
fn open_rejects_exact_fit_room_below_rule() {
    with_test_eal(|eal| {
        for (mtu, required_room, short_rooms) in
            [(1500, 2048, &[1514, 2047][..]), (9000, 9216, &[9215][..])]
        {
            let fixture = Fixture::new();
            let mut config = fixture.config();
            config.mtu = mtu;
            config.tx_pool.data_room_size = RTE_PKTMBUF_HEADROOM as u16 + mtu + 14;
            config.frame_pool.data_room_size = config.tx_pool.data_room_size;
            let (stops, closes) = (STOP_CALLS.get(), CLOSE_CALLS.get());
            assert_no_pools();
            for &room in short_rooms {
                config.rx_pool.data_room_size = RTE_PKTMBUF_HEADROOM as u16 + room;
                let error = unsafe { Port::open(eal, config) }.unwrap_err();
                assert_eq!(
                    error.cause,
                    PortError::InvalidSettings(
                        "RX usable room must be at least ceil1024(MTU + 26) for single-segment RX"
                    )
                );
                assert!(error.retained.is_none());
                assert!(error.rollback_error.is_none());
                assert_eq!((STOP_CALLS.get(), CLOSE_CALLS.get()), (stops, closes));
                assert_eq!(unsafe { rte_eth_dev_is_valid_port(fixture.port_id) }, 1);
                assert_eq!(
                    unsafe { rte_eth_dev_start(fixture.port_id) },
                    -(EINVAL as i32)
                );
                assert_no_pools();
            }
            config.rx_pool.data_room_size = RTE_PKTMBUF_HEADROOM as u16 + required_room;
            let port = unsafe { Port::open(eal, config) }.unwrap();
            assert_eq!(in_use(&port), (0, 0));
            port.try_close().unwrap();
            assert_no_pools();
            fixture.close().unwrap();
        }
    });
}

#[switch_test_support::pinned_test]
fn open_fails_when_pmd_reports_scattered_rx() {
    with_test_eal(|eal| {
        let fixture = Fixture::new();
        let guard = FaultGuard::new(Faults {
            rxq_info_scattered_rx: Some(1),
            ..Faults::default()
        });
        let (stops, closes) = (STOP_CALLS.get(), CLOSE_CALLS.get());
        let error = unsafe { Port::open(eal, fixture.config()) }.unwrap_err();
        assert_eq!(
            error.cause,
            PortError::InvalidSettings(
                "PMD enabled scattered RX; only single-segment RX is supported"
            )
        );
        assert!(error.retained.is_none());
        assert!(error.rollback_error.is_none());
        assert_eq!(
            (STOP_CALLS.get(), CLOSE_CALLS.get()),
            (stops + 1, closes + 1)
        );
        assert_eq!(unsafe { rte_eth_dev_is_valid_port(fixture.port_id) }, 0);
        assert_no_pools();
        drop(guard);
        fixture.close().unwrap();
    });
}

#[switch_test_support::pinned_test]
fn frame_pool_layout_share_and_exhaustion() {
    with_test_eal(|eal| {
        let fixture = Fixture::new();
        let port = unsafe { Port::open(eal, fixture.config()) }.unwrap();
        let pool = port.frame_pool();
        let source = port.frame_source();
        assert_eq!(pool.count(), 63);
        let frame = source.alloc().unwrap();
        assert_eq!(frame.ctx().cast::<rte_mempool>(), pool.mempool());
        assert_eq!(frame.len(), 1500 - 28);
        let frame = frame.freeze();
        // SAFETY: this frame came from the port's producer.
        let raw = unsafe { smoltcp::phy::frame_mbuf(&frame) }.as_ptr();
        assert_eq!(unsafe { (*raw).refcnt() }, 1);
        let mut frame = frame.try_own().unwrap();
        unsafe {
            assert_eq!((*raw).data_off(), RTE_PKTMBUF_HEADROOM as u16 + 42);
            assert_eq!(((*raw).data_len(), (*raw).pkt_len()), (0, 0));
            assert_eq!(frame.as_ptr(), (*raw).data_ptr());
            // The fixture's frame data room is exactly headroom + 1514, so the
            // payload room ends at the buffer's end.
            assert_eq!(
                usize::from((*raw).data_off()) + frame.len(),
                usize::from((*raw).buf_len())
            );
        }
        frame.as_mut().fill(0xa5);
        let frame = frame.freeze();

        let shared = frame.clone();
        assert_eq!(unsafe { (*raw).refcnt() }, 2);
        let frame = frame.try_own().expect_err("shared frame stays immutable");
        let shared = shared.try_own().expect_err("shared clone stays immutable");
        drop(frame);
        assert_eq!(unsafe { (*raw).refcnt() }, 1);
        let shared = shared.try_own().expect("the remaining reference is exclusive");
        assert!(shared.iter().all(|&byte| byte == 0xa5));
        assert_eq!(pool.in_use_count(), 1);
        drop(shared);
        assert_eq!(pool.in_use_count(), 0);

        let all: Vec<_> = std::iter::from_fn(|| source.alloc().map(|frame| frame.freeze())).collect();
        assert_eq!(all.len(), 63);
        assert_eq!(pool.in_use_count(), 63);
        let mut owners: Vec<_> = all.iter().map(|frame| unsafe { smoltcp::phy::frame_mbuf(frame) }).collect();
        owners.sort();
        owners.dedup();
        assert_eq!(owners.len(), 63);
        drop(all);
        assert_eq!(pool.in_use_count(), 0);
        // Every object came back exactly once.
        let again: Vec<_> = std::iter::from_fn(|| source.alloc().map(|frame| frame.freeze())).collect();
        let mut again_owners: Vec<_> = again.iter().map(|frame| unsafe { smoltcp::phy::frame_mbuf(frame) }).collect();
        again_owners.sort();
        assert_eq!(again_owners, owners);
        drop((again, source));
        port.try_close().unwrap();
        fixture.close().unwrap();
        assert_no_pools();
    });
}

#[switch_test_support::pinned_test]
fn actual_late_tx_queue_failure_rolls_back_and_start_error_stops_running_port() {
    with_test_eal(|eal| {
        for fault in [
            Faults {
                tx_queue: 1,
                ..Faults::default()
            },
            Faults {
                start_after_success: true,
                ..Faults::default()
            },
        ] {
            let fixture = Fixture::new();
            let guard = FaultGuard::new(fault);
            let stops = STOP_CALLS.get();
            let error = unsafe { Port::open(eal, fixture.config()) }.unwrap_err();
            let expected = if fault.start_after_success {
                "rte_eth_dev_start"
            } else {
                "rte_eth_tx_queue_setup"
            };
            assert!(
                matches!(error.cause, PortError::Dpdk { operation, .. } if operation == expected)
            );
            assert!(error.retained.is_none());
            assert_eq!(STOP_CALLS.get(), stops + 1);
            assert_eq!(unsafe { rte_eth_dev_is_valid_port(fixture.port_id) }, 0);
            assert_no_pools();
            drop(guard);
        }
    });
}

#[switch_test_support::pinned_test]
fn actual_config_readback_validation_rejects_changed_mtu() {
    with_test_eal(|eal| {
        let fixture = Fixture::new();
        let port = unsafe { Port::open(eal, fixture.config()) }.unwrap();
        let mut conf: rte_eth_conf = unsafe { std::mem::zeroed() };
        assert_eq!(
            unsafe { rte_eth_dev_conf_get(fixture.port_id, &mut conf) },
            0
        );
        assert_eq!(check_configuration(1500, Offloads::default(), &conf), Ok(()));
        // Mutate the real readback to test validation, not PMD behavior.
        conf.rxmode.mtu = 1499;
        assert_eq!(
            check_configuration(1500, Offloads::default(), &conf),
            Err(PortError::InvalidSettings("PMD changed the requested MTU"))
        );
        port.try_close().unwrap();
        assert_eq!(fixture.close(), Ok(()));
        assert_no_pools();
    });
}

const RX_CHECKSUM: Offloads = Offloads {
    rx_timestamp: false,
    rx_checksum: true,
    tx_tcp_checksum: false,
    tx_udp_checksum: false,
};
const TX_CHECKSUM: Offloads = Offloads {
    rx_timestamp: false,
    rx_checksum: false,
    tx_tcp_checksum: true,
    tx_udp_checksum: false,
};
const BOTH_CHECKSUMS: Offloads = Offloads {
    rx_timestamp: false,
    rx_checksum: true,
    tx_tcp_checksum: true,
    tx_udp_checksum: false,
};

const TX_UDP_CHECKSUM: Offloads = Offloads {
    rx_timestamp: false,
    rx_checksum: false,
    tx_tcp_checksum: false,
    tx_udp_checksum: true,
};

const TX_TCP_UDP_CHECKSUMS: Offloads = Offloads {
    rx_timestamp: false,
    rx_checksum: false,
    tx_tcp_checksum: true,
    tx_udp_checksum: true,
};

#[switch_test_support::pinned_test]
fn missing_requested_offload_is_error() {
    with_test_eal(|eal| {
        let fixture = Fixture::new();
        for (offloads, message) in [
            (RX_CHECKSUM, "PMD lacks the requested RX IPv4/TCP/UDP checksum offload"),
            (TX_CHECKSUM, "PMD lacks the requested TX TCP checksum offload"),
            (TX_UDP_CHECKSUM, "PMD lacks the requested TX UDP checksum offload"),
            (TX_TCP_UDP_CHECKSUMS, "PMD lacks the requested TX TCP checksum offload"),
            (BOTH_CHECKSUMS, "PMD lacks the requested RX IPv4/TCP/UDP checksum offload"),
        ] {
            let config = PortConfig {
                offloads,
                ..fixture.config()
            };
            let error = unsafe { Port::open(eal, config) }.unwrap_err();
            assert_eq!(error.cause, PortError::InvalidSettings(message));
            assert!(error.retained.is_none());
            assert!(error.rollback_error.is_none());
            assert_eq!(unsafe { rte_eth_dev_is_valid_port(fixture.port_id) }, 1);
            assert_eq!(
                unsafe { rte_eth_dev_start(fixture.port_id) },
                -(EINVAL as i32)
            );
            assert_no_pools();
        }

        let port = unsafe { Port::open(eal, fixture.config()) }.unwrap();
        let mut conf: rte_eth_conf = unsafe { std::mem::zeroed() };
        assert_eq!(
            unsafe { rte_eth_dev_conf_get(fixture.port_id, &mut conf) },
            0
        );
        // Mutate the real readback to test validation, not PMD behavior.
        let dropped = Err(PortError::InvalidSettings("PMD dropped requested offloads"));
        assert_eq!(check_configuration(1500, RX_CHECKSUM, &conf), dropped);
        assert_eq!(check_configuration(1500, TX_CHECKSUM, &conf), dropped);
        assert_eq!(check_configuration(1500, TX_UDP_CHECKSUM, &conf), dropped);
        conf.txmode.offloads = TX_OFFLOAD_TCP_CKSUM;
        assert_eq!(check_configuration(1500, TX_TCP_UDP_CHECKSUMS, &conf), dropped);
        conf.txmode.offloads = 0;
        conf.rxmode.offloads = RX_OFFLOAD_IPV4_CKSUM;
        assert_eq!(check_configuration(1500, RX_CHECKSUM, &conf), dropped);
        conf.rxmode.offloads = RX_OFFLOAD_IPV4_CKSUM | RX_OFFLOAD_TCP_CKSUM;
        assert_eq!(check_configuration(1500, RX_CHECKSUM, &conf), dropped);
        conf.rxmode.offloads = RX_OFFLOAD_IPV4_CKSUM | RX_OFFLOAD_UDP_CKSUM | RX_OFFLOAD_TCP_CKSUM;
        assert_eq!(check_configuration(1500, RX_CHECKSUM, &conf), Ok(()));
        assert_eq!(check_configuration(1500, BOTH_CHECKSUMS, &conf), dropped);
        port.try_close().unwrap();
        assert_eq!(fixture.close(), Ok(()));
        assert_no_pools();
    });
}

type Frames = Vec<(*mut rte_mbuf, Vec<u8>)>;

fn expected(identities: &[*mut rte_mbuf], base: u8) -> Frames {
    (base..)
        .zip(identities)
        .map(|(value, &identity)| (identity, vec![value, 0x55, 0xaa, value]))
        .collect()
}

fn pending_frames(pending: &VecDeque<TxPacket>) -> Frames {
    pending
        .iter()
        .map(|packet| (packet.as_ptr(), packet.data().to_vec()))
        .collect()
}

fn staged_frames(staged: &VecDeque<Packet>) -> Frames {
    staged
        .iter()
        .map(|packet| (packet.0.as_ptr(), packet.data().to_vec()))
        .collect()
}

fn mbuf_frames(packets: &[Mbuf]) -> Frames {
    packets
        .iter()
        .map(|packet| (packet.as_ptr(), packet.data().to_vec()))
        .collect()
}

fn stage(port: &Port, pending: &mut VecDeque<TxPacket>, base: u8, count: u8) -> Vec<*mut rte_mbuf> {
    let mut identities = Vec::with_capacity(usize::from(count));
    for value in base..base + count {
        let mut packet = port.alloc_tx(4).unwrap();
        packet
            .data_mut()
            .copy_from_slice(&[value, 0x55, 0xaa, value]);
        identities.push(packet.0.as_ptr());
        pending.push_back(packet.into());
    }
    identities
}

/// The ring peer takes ownership of up to `max` packets from the port's TX ring.
pub(crate) fn peer_receive(fixture: &Fixture, max: u32) -> Vec<Mbuf> {
    ring_take(fixture.rings[1], max)
}

/// Take ownership of up to `max` packets queued in `ring`.
fn ring_take(ring: *mut rte_ring, max: u32) -> Vec<Mbuf> {
    let mut raw = [null_mut::<c_void>(); 16];
    let count = unsafe { dpdk_raw_ring_dequeue_burst(ring, raw.as_mut_ptr(), max, null_mut()) };
    raw[..count as usize]
        .iter()
        .map(|&packet| unsafe { Mbuf::from_raw(NonNull::new_unchecked(packet.cast())) })
        .collect()
}

#[switch_test_support::pinned_test]
fn tx_burst_transfers_accepted_prefix_and_retries_ordered_suffix_after_saturation() {
    with_test_eal(|eal| {
        let fixture = Fixture::new();
        let mut port = unsafe { Port::open(eal, fixture.config()) }.unwrap();
        let mut pending = VecDeque::with_capacity(16);
        assert_eq!(port.tx_burst(&mut pending), Ok(0));

        let ids = stage(&port, &mut pending, 10, 9);
        // Full acceptance of one four-packet burst.
        assert_eq!(port.tx_burst(&mut pending), Ok(4));
        assert_eq!(pending_frames(&pending), expected(&ids[4..], 14));
        // The eight-slot ring holds seven: partial acceptance.
        assert_eq!(port.tx_burst(&mut pending), Ok(3));
        assert_eq!(pending_frames(&pending), expected(&ids[7..], 17));
        // Saturated ring: zero acceptance leaves the suffix intact.
        assert_eq!(port.tx_burst(&mut pending), Ok(0));
        assert_eq!(pending_frames(&pending), expected(&ids[7..], 17));
        // Ring-accepted packets stay live until the peer releases them.
        assert_eq!(port.tx.in_use_count(), 9);
        let received = peer_receive(&fixture, 4);
        assert_eq!(mbuf_frames(&received), expected(&ids[..4], 10));
        drop(received);
        assert_eq!(port.tx.in_use_count(), 5);
        let received = peer_receive(&fixture, 16);
        assert_eq!(mbuf_frames(&received), expected(&ids[4..7], 14));
        drop(received);
        assert_eq!(port.tx_burst(&mut pending), Ok(2));
        assert!(pending.is_empty());
        let received = peer_receive(&fixture, 16);
        assert_eq!(mbuf_frames(&received), expected(&ids[7..], 17));
        drop(received);
        assert_eq!(port.tx.in_use_count(), 0);

        // PMD-chosen partial and zero acceptance below the ring's capacity.
        let ids = stage(&port, &mut pending, 40, 3);
        let guard = FaultGuard::new(Faults {
            tx_accept_limit: Some(1),
            ..Faults::default()
        });
        assert_eq!(port.tx_burst(&mut pending), Ok(1));
        assert_eq!(pending_frames(&pending), expected(&ids[1..], 41));
        FAULTS.set(Faults {
            tx_accept_limit: Some(0),
            ..Faults::default()
        });
        assert_eq!(port.tx_burst(&mut pending), Ok(0));
        assert_eq!(pending_frames(&pending), expected(&ids[1..], 41));
        drop(guard);
        assert_eq!(port.tx_burst(&mut pending), Ok(2));
        let received = peer_receive(&fixture, 16);
        assert_eq!(mbuf_frames(&received), expected(&ids, 40));
        drop(received);
        assert_eq!(port.tx.in_use_count(), 0);
        port.try_close().unwrap();
        fixture.close().unwrap();
        assert_no_pools();
    });
}

/// Every TX mbuf (the fixture pool holds 63), each with a live owner.
fn exhaust_tx_pool(port: &Port) -> Vec<Packet> {
    let held: Vec<Packet> = (0..63).map(|_| port.alloc_tx(4).unwrap()).collect();
    assert_eq!(port.tx.in_use_count(), 63);
    held
}

#[switch_test_support::pinned_test]
fn alloc_tx_retries_once_after_cleanup_reclaims_sent_mbufs() {
    with_test_eal(|eal| {
        let fixture = Fixture::new();
        let mut port = unsafe { Port::open(eal, fixture.config()) }.unwrap();
        let mut pending: VecDeque<TxPacket> =
            exhaust_tx_pool(&port).into_iter().map(TxPacket::from).collect();
        // The eight-slot ring takes seven: 4 + 3.
        assert_eq!(port.tx_burst(&mut pending), Ok(4));
        assert_eq!(port.tx_burst(&mut pending), Ok(3));
        assert_eq!(pending.len(), 56);
        assert_eq!(port.tx.in_use_count(), 63);
        let calls = CLEANUP_CALLS.get();
        let guard = FaultGuard::new(Faults {
            cleanup_reclaim_ring: NonNull::new(fixture.rings[1]),
            ..Faults::default()
        });
        let packet = port.alloc_tx(4).unwrap();
        drop(guard);
        assert_eq!(CLEANUP_CALLS.get(), calls + 1);
        assert_eq!(CLEANUP_RESULT.get(), 7);
        assert_eq!(port.tx.in_use_count(), 57);
        drop((packet, pending));
        assert_eq!(port.tx.in_use_count(), 0);
        port.try_close().unwrap();
        fixture.close().unwrap();
        assert_no_pools();
    });
}

/// Producer side of the port's RX ring: enqueue every packet.
pub(crate) fn produce(fixture: &Fixture, packets: &[*mut rte_mbuf]) {
    let raw: Vec<*mut c_void> = packets.iter().map(|&packet| packet.cast()).collect();
    let count = unsafe {
        dpdk_raw_ring_enqueue_burst(fixture.rings[0], raw.as_ptr(), raw.len() as u32, null_mut())
    };
    assert_eq!(count as usize, raw.len());
}

/// A supported frame from the port's own RX pool, as NIC RX provisioning supplies.
fn rx_frame(port: &Port, value: u8) -> *mut rte_mbuf {
    rx_frame_bytes(port, &[value, 0x55, 0xaa, value])
}

/// A supported frame holding exactly `bytes`, from the port's own RX pool.
pub(crate) fn rx_frame_bytes(port: &Port, bytes: &[u8]) -> *mut rte_mbuf {
    let mut packet = port.rx.alloc_with_len(bytes.len() as u16).unwrap();
    packet.data_mut().copy_from_slice(bytes);
    packet.into_raw().as_ptr()
}

pub(crate) fn enable_rx_checksum(port: &mut Port) {
    port.rx_checksum = true;
}

pub(crate) fn enable_rx_timestamp(port: &mut Port) {
    port.rx_timestamp = Some(register_rx_timestamp().unwrap());
}

fn rx(accepted: usize, rejected: usize) -> Result<RxBurst, PortError> {
    Ok(RxBurst {
        accepted,
        rejected,
    })
}

#[switch_test_support::pinned_test]
fn rx_into_buf_aliases_mbuf_and_frees_to_rx_pool() {
    with_test_eal(|eal| {
        let fixture = Fixture::new();
        let config = fixture.config();
        // SAFETY: the fixture owns the ring port and EAL pins this owner thread.
        let mut port = unsafe { Port::open(eal, config) }.unwrap();
        let bytes = b"owned receive frame";
        let raw = rx_frame_bytes(&port, bytes);
        // SAFETY: the producer owns this live RX-pool mbuf before enqueue.
        let data = unsafe { (*raw).data_ptr() };
        produce(&fixture, &[raw]);
        let mut staged = VecDeque::with_capacity(1);
        assert_eq!(port.rx_burst(&mut staged), rx(1, 0));
        let packet = staged.pop_front().unwrap();
        assert_eq!(packet.as_ptr(), raw);
        let frame = packet.into_rx_buf();
        assert_eq!(frame.as_slice().as_ptr(), data.cast_const());
        assert_eq!(frame.as_slice(), bytes);
        assert_eq!(in_use(&port), (1, 0));
        drop(frame);
        assert_eq!(in_use(&port), (0, 0));

        let all: Vec<Mbuf> = std::iter::from_fn(|| port.rx.alloc()).collect();
        assert_eq!(all.len(), config.rx_pool.count as usize);
        assert_eq!(in_use(&port), (config.rx_pool.count, 0));
        let mut ids: Vec<_> = all.iter().map(Mbuf::as_ptr).collect();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), all.len());
        drop(all);
        assert_eq!(in_use(&port), (0, 0));
        port.try_close().unwrap();
        fixture.close().unwrap();
        assert_no_pools();
    });
}

#[switch_test_support::pinned_test]
fn rx_burst_imports_own_pool_packets_in_order_within_burst_and_spare_capacity() {
    with_test_eal(|eal| {
        let fixture = Fixture::new();
        let mut port = unsafe { Port::open(eal, fixture.config()) }.unwrap();
        let mut staged = VecDeque::with_capacity(16);
        let capacity = staged.capacity();
        assert_eq!(port.rx_burst(&mut staged), rx(0, 0));

        let ids: Vec<_> = (10..16).map(|value| rx_frame(&port, value)).collect();
        produce(&fixture, &ids);
        assert_eq!(port.rx_burst(&mut staged), rx(4, 0));
        assert_eq!(staged_frames(&staged), expected(&ids[..4], 10));
        assert_eq!(port.rx_burst(&mut staged), rx(2, 0));
        assert_eq!(staged_frames(&staged), expected(&ids, 10));

        // One free slot: one import; the rest stay queued in the ring.
        while staged.len() < capacity - 1 {
            staged.push_back(unsafe { Packet::from_restricted(port.rx.alloc().unwrap()) });
        }
        let ids: Vec<_> = (20..23).map(|value| rx_frame(&port, value)).collect();
        produce(&fixture, &ids);
        assert_eq!(port.rx_burst(&mut staged), rx(1, 0));
        let last = staged.back().unwrap();
        assert_eq!((last.0.as_ptr(), last.data()), (ids[0], &[20, 0x55, 0xaa, 20][..]));
        assert_eq!(port.rx_burst(&mut staged), rx(0, 0));
        assert_eq!(staged.capacity(), capacity);
        staged.clear();
        assert_eq!(port.rx.in_use_count(), 2);
        assert_eq!(port.rx_burst(&mut staged), rx(2, 0));
        assert_eq!(staged_frames(&staged), expected(&ids[1..], 21));
        staged.clear();
        assert_eq!(port.rx.in_use_count(), 0);
        port.try_close().unwrap();
        fixture.close().unwrap();
        assert_no_pools();
    });
}

thread_local! {
    static EXT_FREES: Cell<u32> = const { Cell::new(0) };
}

unsafe extern "C" fn count_ext_free(_buf: *mut c_void, _opaque: *mut c_void) {
    EXT_FREES.set(EXT_FREES.get() + 1);
}

#[switch_test_support::pinned_test]
fn rx_burst_frees_valid_unsupported_packets_once_with_standard_free() {
    with_test_eal(|eal| {
        let fixture = Fixture::new();
        let mut config = fixture.config();
        config.rx_burst = 8;
        let mut port = unsafe { Port::open(eal, config) }.unwrap();
        let rx_pool = port.rx.pool();
        let foreign = unsafe {
            rte_pktmbuf_pool_create(
                c"port_foreign".as_ptr(),
                15,
                0,
                0,
                RTE_PKTMBUF_HEADROOM as u16 + 64,
                -1,
            )
        };
        assert!(!foreign.is_null());
        let peer = unsafe {
            PoolManager::new_production(PoolConfig {
                name: c"port_peer_tx",
                count: 15,
                cache_size: 4,
                data_room_size: RTE_PKTMBUF_HEADROOM as u16 + 1514,
                socket_id: -1,
            })
        }
        .unwrap();
        let mut staged = VecDeque::with_capacity(16);

        // Standard pool without the private cache slot.
        let foreign_packet = unsafe { dpdk_raw_pktmbuf_alloc(foreign) };
        assert!(!foreign_packet.is_null());
        let chained = rx_frame(&port, 0);
        assert_eq!(
            unsafe { dpdk_raw_pktmbuf_chain(chained, rx_frame(&port, 1)) },
            0
        );
        let shared = rx_frame(&port, 2);
        assert_eq!(unsafe { dpdk_raw_mbuf_refcnt_update(shared, 1) }, 2);
        let shared_held = unsafe { Mbuf::from_raw(NonNull::new_unchecked(shared)) };
        let direct = rx_frame(&port, 3);
        let direct_held = unsafe { Mbuf::from_raw(NonNull::new_unchecked(direct)) };
        let indirect = unsafe { dpdk_raw_pktmbuf_clone(direct, rx_pool) };
        assert!(!indirect.is_null());
        assert_eq!(direct_held.refcount(), 2);
        let ids = [rx_frame(&port, 10), rx_frame(&port, 11), rx_frame(&port, 12)];
        produce(
            &fixture,
            &[
                ids[0],
                foreign_packet,
                ids[1],
                chained,
                shared,
                indirect,
                ids[2],
            ],
        );
        assert_eq!(port.rx_burst(&mut staged), rx(3, 4));
        assert_eq!(staged_frames(&staged), expected(&ids, 10));
        assert_eq!(unsafe { rte_mempool_in_use_count(foreign) }, 0);
        assert_eq!(shared_held.refcount(), 1);
        assert_eq!(direct_held.refcount(), 1);
        // Staged three plus the two test-held references; chain and clone returned.
        assert_eq!(port.rx.in_use_count(), 5);
        drop((shared_held, direct_held));
        staged.clear();
        assert_eq!(port.rx.in_use_count(), 0);

        // A real chain whose packet length equals its head's data length: only
        // the segment count and link reject it.
        let chained = rx_frame(&port, 4);
        let tail = port.rx.alloc_with_len(0).unwrap().into_raw().as_ptr();
        assert_eq!(unsafe { dpdk_raw_pktmbuf_chain(chained, tail) }, 0);
        let head = unsafe { &*chained };
        assert_eq!((head.nb_segs(), head.next()), (2, tail));
        assert_eq!(head.pkt_len(), u32::from(head.data_len()));
        assert_eq!(port.rx.in_use_count(), 2);
        let ids = [rx_frame(&port, 30), rx_frame(&port, 31)];
        produce(&fixture, &[ids[0], chained, ids[1]]);
        assert_eq!(port.rx_burst(&mut staged), rx(2, 1));
        assert_eq!(staged_frames(&staged), expected(&ids, 30));
        assert_eq!(port.rx.in_use_count(), 2);
        staged.clear();
        assert_eq!(port.rx.in_use_count(), 0);

        let mut storage = [0u64; 64];
        let external = port.rx.alloc().unwrap().into_raw().as_ptr();
        assert_eq!(
            unsafe {
                dpdk_raw_pktmbuf_attach_extbuf(
                    external,
                    storage.as_mut_ptr().cast(),
                    512,
                    Some(count_ext_free),
                    null_mut(),
                )
            },
            0
        );
        unsafe {
            (*external).set_data_len(4);
            (*external).set_pkt_len(4);
        }
        let too_long = rx_frame(&port, 4);
        unsafe {
            let length = (*too_long).buf_len() - (*too_long).data_off() + 1;
            (*too_long).set_data_len(length);
            (*too_long).set_pkt_len(u32::from(length));
        }
        let mismatched = rx_frame(&port, 5);
        unsafe { (*mismatched).set_pkt_len(5) };
        // Compatible production pool, but not this port's RX pool.
        let peer_packet = peer.alloc_with_len(4).unwrap().into_raw().as_ptr();
        let id = rx_frame(&port, 13);
        let ext_frees = EXT_FREES.get();
        produce(
            &fixture,
            &[external, too_long, mismatched, peer_packet, id],
        );
        assert_eq!(port.rx_burst(&mut staged), rx(1, 4));
        assert_eq!(staged_frames(&staged), expected(&[id], 13));
        assert_eq!(EXT_FREES.get(), ext_frees + 1);
        assert_eq!(peer.in_use_count(), 0);
        assert_eq!(port.rx.in_use_count(), 1);
        staged.clear();
        assert_eq!(port.rx.in_use_count(), 0);

        drop(peer);
        unsafe { rte_mempool_free(foreign) };
        port.try_close().unwrap();
        fixture.close().unwrap();
        assert_no_pools();
    });
}

pub(crate) fn in_use(port: &Port) -> (u32, u32) {
    (port.rx.in_use_count(), port.tx.in_use_count())
}

#[switch_test_support::pinned_test]
fn shutdown_refuses_until_staged_queued_and_ring_held_packets_each_return_once() {
    with_test_eal(|eal| {
        let fixture = Fixture::new();
        let mut port = unsafe { Port::open(eal, fixture.config()) }.unwrap();
        let mut staged = VecDeque::with_capacity(16);
        let mut pending = VecDeque::with_capacity(16);
        let rx_ids: Vec<_> = (10..15).map(|value| rx_frame(&port, value)).collect();
        produce(&fixture, &rx_ids);
        assert_eq!(port.rx_burst(&mut staged), rx(4, 0));
        let tx_ids = stage(&port, &mut pending, 50, 9);
        assert_eq!(port.tx_burst(&mut pending), Ok(4));
        assert_eq!(port.tx_burst(&mut pending), Ok(3));
        // RX: four staged, one unreceived in the ring. TX: two queued, seven in the ring.
        assert_eq!(in_use(&port), (5, 9));

        // A refused stop leaves the device started but ends packet transfers.
        let guard = FaultGuard::new(Faults {
            stop_before_call: true,
            ..Faults::default()
        });
        let (mut port, error) = port.try_close().unwrap_err();
        drop(guard);
        assert_eq!(
            error,
            PortError::Dpdk {
                operation: "rte_eth_dev_stop",
                code: -5
            }
        );
        assert_eq!(port.tx_burst(&mut pending), Err(PortError::NotReady));
        assert_eq!(port.rx_burst(&mut staged), Err(PortError::NotReady));
        assert_eq!(pending_frames(&pending), expected(&tx_ids[7..], 57));
        assert_eq!(staged_frames(&staged), expected(&rx_ids[..4], 10));

        // Stopped and closed; every packet is still owned somewhere.
        let (port, error) = port.try_close().unwrap_err();
        assert_eq!(error, PortError::OutstandingBuffers { rx: 5, tx: 9, frame: 0 });
        assert_eq!(unsafe { rte_eth_dev_is_valid_port(fixture.port_id) }, 0);

        // Adapter-owned packets return first; the queued TX suffix is never sent.
        drop((staged, pending));
        let (port, error) = port.try_close().unwrap_err();
        assert_eq!(error, PortError::OutstandingBuffers { rx: 1, tx: 7, frame: 0 });

        // The ring owner drains transport-held packets.
        assert_eq!(
            mbuf_frames(&ring_take(fixture.rings[1], 16)),
            expected(&tx_ids[..7], 50)
        );
        assert_eq!(
            mbuf_frames(&ring_take(fixture.rings[0], 16)),
            expected(&rx_ids[4..], 14)
        );
        port.try_close().unwrap();
        assert_no_pools();
        fixture.close().unwrap();
    });
}

