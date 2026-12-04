//! Raw bindings to DPDK 25.11.3, plus C shims for the DPDK functions that exist only as
//! inline C. Builds only on Linux with DPDK 25.11.3 installed, or in the repository's
//! Docker image.
//!
//! The bindings and shims are `unsafe` building blocks for `switch-buffer` and
//! `dpdk-smoltcp`; applications do not call them. A program that starts DPDK by hand uses
//! [`only_allowed_cpu`] to find the CPU for DPDK's `--lcores=<id>@<cpu>`.
#![allow(non_upper_case_globals)]
#![allow(non_camel_case_types)]
#![allow(non_snake_case)]
#![allow(dead_code)]

// bindgen-generated code.
#[allow(clippy::missing_safety_doc, clippy::useless_transmute, clippy::unnecessary_cast, clippy::ptr_offset_with_cast)]
mod bindings {
    include!(concat!(env!("OUT_DIR"), "/bindings.rs"));
}
pub use bindings::*;

mod affinity;
pub use affinity::{only_allowed_cpu, AffinityError};

// Shim functions for DPDK inline functions
#[link(name = "switch_dpdk_shim")]
unsafe extern "C" {
    /// Direct inline ethdev calls: valid started port/queue and writable pointer array.
    /// TX transfers only the returned prefix; RX transfers every returned pointer.
    pub fn dpdk_raw_eth_rx_burst(
        port: u16,
        queue: u16,
        packets: *mut *mut rte_mbuf,
        count: u16,
    ) -> u16;
    pub fn dpdk_raw_eth_tx_burst(
        port: u16,
        queue: u16,
        packets: *mut *mut rte_mbuf,
        count: u16,
    ) -> u16;
    /// Requires a valid started port/queue and exclusively writable mbufs.
    /// Returns the prepared prefix length.
    pub fn dpdk_raw_eth_tx_prepare(
        port: u16,
        queue: u16,
        packets: *mut *mut rte_mbuf,
        count: u16,
    ) -> u16;
    /// Requires an exclusively writable mbuf with TX offload flags and lengths set.
    pub fn dpdk_raw_net_intel_cksum_prepare(m: *mut rte_mbuf) -> std::ffi::c_int;

    /// Ring calls require valid ring/storage and its producer/consumer discipline.
    /// Enqueue transfers the returned prefix; dequeue transfers returned objects.
    pub fn dpdk_raw_ring_enqueue_burst(
        ring: *mut rte_ring,
        objects: *const *mut std::ffi::c_void,
        count: std::ffi::c_uint,
        free_space: *mut std::ffi::c_uint,
    ) -> std::ffi::c_uint;
    pub fn dpdk_raw_ring_dequeue_burst(
        ring: *mut rte_ring,
        objects: *mut *mut std::ffi::c_void,
        count: std::ffi::c_uint,
        available: *mut std::ffi::c_uint,
    ) -> std::ffi::c_uint;


    /// Get the current thread's DPDK error number.
    pub fn switch_errno() -> std::ffi::c_int;

    /// Get the current thread's DPDK lcore ID, or u32::MAX if unregistered.
    pub fn switch_lcore_id() -> u32;

    /// Get cache pointer for pool+lcore. Call ONCE at pool init, store result.
    /// Returns null if the calling thread has no lcore ID or caches are disabled.
    pub fn switch_get_pool_cache(mp: *mut rte_mempool) -> *mut rte_mempool_cache;

    /// Alloc through `cache`, the caller's precomputed per-lcore cache of `mp`.
    /// Cache pointer must come from switch_get_pool_cache called on same lcore.
    pub fn switch_pktmbuf_alloc_fast(
        mp: *mut rte_mempool,
        cache: *mut rte_mempool_cache,
    ) -> *mut rte_mbuf;

    /// Optimized single-segment free with musttail structure.
    /// Handles refcount, direct/indirect/external correctly.
    /// Uses tail calls to keep fast path tight.
    pub fn switch_pktmbuf_free_seg(m: *mut rte_mbuf);

    /// Minimal free - ONLY for refcnt==1, no chain, direct buffer
    /// No refcount check, no indirect/external handling.
    pub fn switch_pktmbuf_free_minimal(m: *mut rte_mbuf);

    /// Cold slow path: refill `cache` from `mp` without resetting mbuf fields.
    pub fn switch_pktmbuf_alloc_refill_raw(
        mp: *mut rte_mempool,
        cache: *mut rte_mempool_cache,
    ) -> *mut rte_mbuf;

    /// Cold slow path: flush excess entries from `cache` to `m->pool` and store `m`.
    pub fn switch_pktmbuf_cache_flush_and_put(
        cache: *mut rte_mempool_cache,
        m: *mut rte_mbuf,
    );

    /// Cold slow path: handle non-direct or external-buffer single-segment free (`refcnt == 1`).
    pub fn switch_pktmbuf_free_seg_slow(m: *mut rte_mbuf);

    /// Initialize all mbufs in pool with cache pointer.
    /// Call ONCE at pool creation to pre-set cache ptr in every mbuf's priv_data.
    /// After this, alloc path doesn't need to set cache ptr.
    pub fn switch_pool_init_cache_ptrs(mp: *mut rte_mempool, cache: *mut rte_mempool_cache);

    // =========================================================================
    // Raw DPDK wrappers - for tests and benchmark comparison
    // These call standard DPDK functions directly (no optimizations).
    // =========================================================================

    /// Raw DPDK alloc - computes cache from TLS each call.
    pub fn dpdk_raw_pktmbuf_alloc(mp: *mut rte_mempool) -> *mut rte_mbuf;

    /// Raw DPDK free - standard chain-walking free.
    pub fn dpdk_raw_pktmbuf_free(m: *mut rte_mbuf);

    /// Raw DPDK clone - computes cache from TLS each call.
    pub fn dpdk_raw_pktmbuf_clone(md: *mut rte_mbuf, mp: *mut rte_mempool) -> *mut rte_mbuf;

    /// Raw DPDK chain.
    pub fn dpdk_raw_pktmbuf_chain(head: *mut rte_mbuf, tail: *mut rte_mbuf) -> i32;

    /// Raw DPDK refcount update.
    pub fn dpdk_raw_mbuf_refcnt_update(m: *mut rte_mbuf, delta: i16) -> u16;

    /// Raw DPDK external-buffer attach for a direct mbuf with refcnt 1.
    /// Shared info is carved from the end of `buf`; `free_cb(buf, opaque)` runs
    /// when the last reference is released. Returns 0, or -1 if `len` is too small.
    pub fn dpdk_raw_pktmbuf_attach_extbuf(
        m: *mut rte_mbuf,
        buf: *mut std::ffi::c_void,
        len: u16,
        free_cb: Option<unsafe extern "C" fn(*mut std::ffi::c_void, *mut std::ffi::c_void)>,
        opaque: *mut std::ffi::c_void,
    ) -> i32;

    /// Flush per-lcore cache back to pool.
    pub fn switch_mempool_cache_flush(cache: *mut rte_mempool_cache, mp: *mut rte_mempool);

    /// Name of the mempool ops backing `mp` (for example `ring_sp_sc`).
    pub fn switch_mempool_ops_name(mp: *const rte_mempool) -> *const std::ffi::c_char;

    /// Free objects the lcore owning `cache` can allocate from `mp`: the backing
    /// store's count plus `cache`'s length. Other lcores' caches are not counted.
    pub fn switch_mempool_free_count(mp: *const rte_mempool, cache: *const rte_mempool_cache) -> u32;
}

// Verify the bindgen layout of rte_mempool_cache matches the DPDK ABI our inline
// Rust fast paths read and write directly.
const _: () = {
    assert!(std::mem::offset_of!(rte_mempool_cache, size) == 0);
    assert!(std::mem::offset_of!(rte_mempool_cache, flushthresh) == 4);
    assert!(std::mem::offset_of!(rte_mempool_cache, len) == 8);
    assert!(std::mem::offset_of!(rte_mempool_cache, objs) == std::mem::align_of::<rte_mempool_cache>());
};

#[cold]
#[inline(never)]
unsafe fn alloc_refill_raw_cold(
    mp: *mut rte_mempool,
    cache: *mut rte_mempool_cache,
) -> *mut rte_mbuf {
    switch_pktmbuf_alloc_refill_raw(mp, cache)
}

#[cold]
#[inline(never)]
unsafe fn cache_flush_and_put_cold(cache: *mut rte_mempool_cache, m: *mut rte_mbuf) {
    switch_pktmbuf_cache_flush_and_put(cache, m)
}

#[cold]
#[inline(never)]
unsafe fn free_seg_slow_cold(m: *mut rte_mbuf) {
    switch_pktmbuf_free_seg_slow(m)
}

/// Pop an mbuf directly from `cache` without resetting its metadata fields.
///
/// Falls back to the cold C refill path when `cache` is empty. Callers MUST
/// initialize the hot metadata fields they rely on (`next`, `data_off`,
/// `data_len`, `pkt_len`, `nb_segs`, `ol_flags`, `tx_offload`).
///
/// # Safety
/// `mp` and `cache` must be valid and non-null, and `cache` must be the calling
/// lcore's cache for `mp`.
#[inline(always)]
pub unsafe fn alloc_raw_fast(
    mp: *mut rte_mempool,
    cache: *mut rte_mempool_cache,
) -> *mut rte_mbuf {
    debug_assert!(!mp.is_null());
    debug_assert!(!cache.is_null());
    let len = (*cache).len;
    if len > 0 {
        let new_len = len - 1;
        (*cache).len = new_len;
        let m = (*cache).objs.as_ptr().add(new_len as usize).read() as *mut rte_mbuf;
        debug_assert!(!m.is_null());
        debug_assert_eq!((*m).pool, mp);
        debug_assert_eq!((*m).refcnt(), 1);
        return m;
    }
    alloc_refill_raw_cold(mp, cache)
}

/// Pop an mbuf directly from `cache` and reset its hot metadata fields once.
///
/// Only the hot TX/packet-framing metadata fields (`next`, `data_off`,
/// `data_len`, `pkt_len`, `nb_segs`, `ol_flags`, `tx_offload`) are reset;
/// non-hot RX metadata fields (`port`, `packet_type`, `vlan_tci`,
/// `vlan_tci_outer`) are left uncleared and must not be assumed zeroed.
///
/// # Safety
/// Same as [`alloc_raw_fast`], and every mbuf in `mp` must have
/// `buf_len >= RTE_PKTMBUF_HEADROOM`.
#[inline(always)]
pub unsafe fn alloc_fast(
    mp: *mut rte_mempool,
    cache: *mut rte_mempool_cache,
) -> *mut rte_mbuf {
    let m = alloc_raw_fast(mp, cache);
    if !m.is_null() {
        let mbuf = &mut *m;
        mbuf.set_next(std::ptr::null_mut());
        mbuf.set_data_off(RTE_PKTMBUF_HEADROOM as u16);
        mbuf.set_data_len(0);
        mbuf.set_pkt_len(0);
        mbuf.set_nb_segs(1);
        mbuf.set_ol_flags(0);
        mbuf.set_tx_offload(0);
    }
    m
}

/// Rust-inlined fast-path free for direct, single-segment, unshared (`refcnt == 1`) mbufs.
///
/// Pushes `m` directly into the per-lcore mempool cache stored in its 8-byte
/// private slot, calling into C only when `cache.len >= cache.flushthresh`.
///
/// # Safety
/// `m` must be non-null, direct, single-segment (`nb_segs == 1`, `next == NULL`),
/// `refcnt == 1`, without external buffer, from a pool initialized with
/// `switch_pool_init_cache_ptrs`, and called on the cache's owning lcore.
#[inline(always)]
pub unsafe fn free_minimal(m: *mut rte_mbuf) {
    debug_assert!(!m.is_null());
    debug_assert_eq!((*m).refcnt(), 1);
    debug_assert_eq!((*m).nb_segs(), 1);
    debug_assert_eq!((*m).ol_flags & (RTE_MBUF_F_INDIRECT | RTE_MBUF_F_EXTERNAL), 0);
    let cache = *(m.add(1) as *const *mut rte_mempool_cache);
    debug_assert!(!cache.is_null());
    let len = (*cache).len;
    if len < (*cache).flushthresh {
        (*m).next = std::ptr::null_mut();
        (*cache).objs.as_mut_ptr().add(len as usize).write(m.cast());
        (*cache).len = len + 1;
    } else {
        cache_flush_and_put_cold(cache, m);
    }
}

/// Rust-inlined refcount-aware single-segment free.
///
/// Decrements `refcnt` in place if shared (`refcnt > 1`), returns direct mbufs
/// directly to the per-lcore cache via [`free_minimal`], and falls back to the
/// cold C path only for indirect or external-buffer mbufs.
///
/// # Safety
/// `m` must be non-null and owned by the caller on the cache's owning lcore,
/// from a pool initialized with `switch_pool_init_cache_ptrs`.
#[inline(always)]
pub unsafe fn free_seg(m: *mut rte_mbuf) {
    debug_assert!(!m.is_null());
    let rc = (*m).refcnt();
    debug_assert!(rc >= 1);
    if rc > 1 {
        (*m).set_refcnt(rc - 1);
        return;
    }
    if ((*m).ol_flags & (RTE_MBUF_F_INDIRECT | RTE_MBUF_F_EXTERNAL)) == 0 {
        (*m).set_nb_segs(1);
        free_minimal(m);
    } else {
        free_seg_slow_cold(m);
    }
}

/// Pure Rust inline methods for rte_mbuf.
/// These bypass C shims for hot-path performance.
impl rte_mbuf {
    /// Get ol_flags field.
    #[inline(always)]
    pub fn ol_flags(&self) -> u64 {
        self.ol_flags
    }

    /// Set ol_flags field.
    #[inline(always)]
    pub fn set_ol_flags(&mut self, val: u64) {
        self.ol_flags = val
    }

    /// Set raw tx_offload field (all L2/L3/L4 offload length bitfields at once).
    #[inline(always)]
    pub fn set_tx_offload(&mut self, val: u64) {
        self.__bindgen_anon_3.tx_offload = val
    }

    /// Set l2_len, l3_len and l4_len bitfields.
    ///
    /// Panics if a length does not fit its DPDK field (7, 9 and 8 bits); a
    /// truncated length would make the PMD read headers at wrong offsets.
    #[inline(always)]
    pub fn set_tx_offload_lengths(&mut self, l2_len: u16, l3_len: u16, l4_len: u16) {
        assert!(
            l2_len < 1 << 7 && l3_len < 1 << 9 && l4_len < 1 << 8,
            "TX offload lengths {l2_len}/{l3_len}/{l4_len} exceed the mbuf fields"
        );
        unsafe {
            let offload = &mut self.__bindgen_anon_3.__bindgen_anon_1;
            offload.set_l2_len(u64::from(l2_len));
            offload.set_l3_len(u64::from(l3_len));
            offload.set_l4_len(u64::from(l4_len));
        }
    }

    /// Get data_off field.
    #[inline(always)]
    pub fn data_off(&self) -> u16 {
        unsafe { self.__bindgen_anon_1.__bindgen_anon_1.data_off }
    }

    /// Set data_off field.
    #[inline(always)]
    pub fn set_data_off(&mut self, val: u16) {
        self.__bindgen_anon_1.__bindgen_anon_1.data_off = val
    }

    /// Get refcnt field (non-atomic read).
    #[inline(always)]
    pub fn refcnt(&self) -> u16 {
        unsafe { self.__bindgen_anon_1.__bindgen_anon_1.refcnt }
    }

    /// Set refcnt field (non-atomic write).
    #[inline(always)]
    pub fn set_refcnt(&mut self, val: u16) {
        self.__bindgen_anon_1.__bindgen_anon_1.refcnt = val
    }

    /// Increment refcnt (non-atomic) with overflow check.
    /// Aborts if refcount would overflow.
    #[inline(always)]
    pub fn refcnt_inc(&mut self) {
        unsafe {
            let r = self.__bindgen_anon_1.__bindgen_anon_1.refcnt;
            if r == u16::MAX {
                // Cold path - will abort, compiler knows this won't return
                Self::refcnt_overflow();
            }
            self.__bindgen_anon_1.__bindgen_anon_1.refcnt = r + 1;
        }
    }

    #[cold]
    #[inline(never)]
    fn refcnt_overflow() -> ! {
        panic!("FATAL: mbuf refcnt overflow (would exceed u16::MAX)");
    }

    /// Decrement refcnt (non-atomic). Returns true if refcnt reached 0.
    #[inline(always)]
    pub fn refcnt_dec(&mut self) -> bool {
        unsafe {
            let r = &mut self.__bindgen_anon_1.__bindgen_anon_1.refcnt;
            debug_assert!(*r > 0, "refcnt_dec() called on mbuf with refcnt=0");
            *r -= 1;
            *r == 0
        }
    }

    /// Get data_len field.
    #[inline(always)]
    pub fn data_len(&self) -> u16 {
        unsafe { self.__bindgen_anon_2.__bindgen_anon_1.data_len }
    }

    /// Set data_len field.
    #[inline(always)]
    pub fn set_data_len(&mut self, val: u16) {
        self.__bindgen_anon_2.__bindgen_anon_1.data_len = val
    }

    /// Get pkt_len field.
    #[inline(always)]
    pub fn pkt_len(&self) -> u32 {
        unsafe { self.__bindgen_anon_2.__bindgen_anon_1.pkt_len }
    }

    /// Set pkt_len field.
    #[inline(always)]
    pub fn set_pkt_len(&mut self, val: u32) {
        self.__bindgen_anon_2.__bindgen_anon_1.pkt_len = val
    }

    /// Get buf_len field.
    #[inline(always)]
    pub fn buf_len(&self) -> u16 {
        unsafe { self.__bindgen_anon_2.__bindgen_anon_1.buf_len }
    }

    /// Get nb_segs field.
    #[inline(always)]
    pub fn nb_segs(&self) -> u16 {
        unsafe { self.__bindgen_anon_1.__bindgen_anon_1.nb_segs }
    }

    /// Set nb_segs field.
    #[inline(always)]
    pub fn set_nb_segs(&mut self, val: u16) {
        self.__bindgen_anon_1.__bindgen_anon_1.nb_segs = val
    }

    /// Get pointer to data start (buf_addr + data_off).
    #[inline(always)]
    pub fn data_ptr(&self) -> *mut u8 {
        unsafe { (self.buf_addr as *mut u8).add(self.data_off() as usize) }
    }

    /// Available headroom (data_off).
    #[inline(always)]
    pub fn headroom(&self) -> u16 {
        self.data_off()
    }

    /// Available tailroom.
    #[inline(always)]
    pub fn tailroom(&self) -> u16 {
        self.buf_len() - self.data_off() - self.data_len()
    }

    /// Prepend n bytes into headroom. Returns pointer to prepended region, or None if insufficient.
    #[inline(always)]
    pub fn prepend(&mut self, n: u16) -> Option<*mut u8> {
        let data_off = self.data_off();
        if n > data_off {
            return None;
        }
        let new_off = data_off - n;
        self.set_data_off(new_off);
        self.set_data_len(self.data_len() + n);
        self.set_pkt_len(self.pkt_len() + n as u32);
        Some(unsafe { (self.buf_addr as *mut u8).add(new_off as usize) })
    }

    /// Adjust (trim front) by n bytes. Returns false if insufficient data.
    #[inline(always)]
    pub fn adjust(&mut self, n: u16) -> bool {
        if n > self.data_len() {
            return false;
        }
        self.set_data_off(self.data_off() + n);
        self.set_data_len(self.data_len() - n);
        self.set_pkt_len(self.pkt_len() - n as u32);
        true
    }

    /// Trim back by n bytes. Returns false if insufficient data.
    #[inline(always)]
    pub fn trim(&mut self, n: u16) -> bool {
        if n > self.data_len() {
            return false;
        }
        self.set_data_len(self.data_len() - n);
        self.set_pkt_len(self.pkt_len() - n as u32);
        true
    }

    /// Get next mbuf in chain (NULL if tail).
    #[inline(always)]
    pub fn next(&self) -> *mut rte_mbuf {
        self.next
    }

    /// Set next mbuf in chain.
    #[inline(always)]
    pub fn set_next(&mut self, next: *mut rte_mbuf) {
        self.next = next;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tx_offload_lengths_fill_dpdk_bit_layout() {
        let mut m: rte_mbuf = unsafe { std::mem::zeroed() };
        m.set_tx_offload_lengths(127, 511, 255);
        assert_eq!(unsafe { m.__bindgen_anon_3.tx_offload }, 0xff_ffff);
        m.set_tx_offload_lengths(14, 20, 32);
        assert_eq!(
            unsafe { m.__bindgen_anon_3.tx_offload },
            14 | 20 << 7 | 32 << 16
        );
    }

    #[test]
    #[should_panic(expected = "exceed the mbuf fields")]
    fn tx_offload_l2_len_overflow_panics() {
        let mut m: rte_mbuf = unsafe { std::mem::zeroed() };
        m.set_tx_offload_lengths(128, 20, 20);
    }
}

#[cfg(all(test, debug_assertions))]
#[test]
fn assume_checked_in_debug_build() {
    unsafe extern "C" {
        fn switch_assume_checked() -> i32;
    }
    assert_eq!(unsafe { switch_assume_checked() }, 1);
}
