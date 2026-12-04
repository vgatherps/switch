//! Thin single-segment Mbuf wrapper following DPDK's model directly.
//!
//! Uses rte_mbuf's data_off and data_len directly - no custom view tracking.

use std::marker::PhantomData;
use std::ptr::NonNull;
use switch_dpdk_sys::{free_seg, rte_mbuf};

/// Thin wrapper around a direct, single-segment `rte_mbuf`.
///
/// Follows DPDK's model directly:
/// - data_off determines where data starts
/// - data_len determines data length
/// - prepend() decreases data_off in place
/// - adj() increases data_off (consumed bytes become headroom)
/// - trim() decreases data_len
/// - share() increments refcount
#[derive(Debug)]
#[repr(transparent)]
pub struct Mbuf {
    mbuf: NonNull<rte_mbuf>,
    _marker: PhantomData<*const ()>, // !Send + !Sync
}

impl Mbuf {
    /// Create an Mbuf from a raw mbuf pointer.
    ///
    /// # Safety
    /// `Drop` frees with `switch_dpdk_sys::free_seg`, not DPDK's chain-walking free.
    /// It decrements `refcnt` without atomics (the C shim requires DPDK built with
    /// `-Dmbuf_refcnt_atomic=false`) and puts a direct mbuf whose count reaches zero
    /// into the `rte_mempool_cache` read from the 8 bytes right after its `rte_mbuf`
    /// header, without locking. The caller must guarantee:
    ///
    /// - The caller transfers one reference on `mbuf`, which is a direct,
    ///   single-segment mbuf (`nb_segs == 1`, `next == NULL`, neither
    ///   `RTE_MBUF_F_INDIRECT` nor `RTE_MBUF_F_EXTERNAL`) that stays valid until
    ///   this `Mbuf` and every alias made from it drop.
    /// - `data_off + data_len <= buf_len` over a valid buffer (`data()` and
    ///   `data_mut()` slice `data_len` bytes at `buf_addr + data_off`).
    /// - `mbuf` comes from a pktmbuf pool with an 8-byte private area whose objects
    ///   had that slot set by `switch_pool_init_cache_ptrs` to a cache of the same
    ///   pool (`PoolManager` constructors do this).
    /// - This is called on the thread whose lcore owns the cache in that slot
    ///   (the thread that took it from `switch_get_pool_cache`). `Mbuf` is neither
    ///   `Send` nor `Sync`, so `Drop` runs here; no other thread may use this mbuf,
    ///   its reference count, or that cache while it lives.
    #[inline]
    pub unsafe fn from_raw(mbuf: NonNull<rte_mbuf>) -> Self {
        Self {
            mbuf,
            _marker: PhantomData,
        }
    }

    /// Create an Mbuf from a raw mbuf pointer, setting initial data length.
    ///
    /// # Safety
    /// Every requirement of [`Mbuf::from_raw`]. In addition, this writes `data_len`
    /// and `pkt_len` before taking ownership, so the caller owns the header
    /// exclusively (no other reference observes it), and `len <= buf_len - data_off`.
    #[inline]
    pub unsafe fn from_raw_with_len(mbuf: NonNull<rte_mbuf>, len: u16) -> Self {
        (*mbuf.as_ptr()).set_data_len(len);
        (*mbuf.as_ptr()).set_pkt_len(len as u32);
        Self {
            mbuf,
            _marker: PhantomData,
        }
    }

    /// Get raw mbuf pointer.
    #[inline(always)]
    pub fn as_ptr(&self) -> *mut rte_mbuf {
        self.mbuf.as_ptr()
    }

    /// Consume Mbuf and return raw mbuf pointer.
    /// Caller takes ownership - Mbuf will not free on drop.
    #[inline]
    pub fn into_raw(self) -> NonNull<rte_mbuf> {
        let ptr = self.mbuf;
        std::mem::forget(self);
        ptr
    }

    #[inline(always)]
    fn mbuf(&self) -> &rte_mbuf {
        unsafe { self.mbuf.as_ref() }
    }

    #[inline(always)]
    fn mbuf_mut(&mut self) -> &mut rte_mbuf {
        unsafe { self.mbuf.as_mut() }
    }

    /// Data slice (from data_off, length data_len).
    #[inline(always)]
    pub fn data(&self) -> &[u8] {
        unsafe {
            std::slice::from_raw_parts(
                self.mbuf().data_ptr(),
                self.mbuf().data_len() as usize,
            )
        }
    }

    /// Mutable data slice. Panics if shared (refcnt > 1).
    #[inline(always)]
    pub fn data_mut(&mut self) -> &mut [u8] {
        assert!(
            self.mbuf().refcnt() == 1,
            "data_mut() called on shared mbuf (refcount = {})",
            self.mbuf().refcnt()
        );
        unsafe {
            std::slice::from_raw_parts_mut(
                self.mbuf().data_ptr(),
                self.mbuf().data_len() as usize,
            )
        }
    }

    /// Try to get mutable data slice. Returns None if shared (refcnt > 1).
    #[inline(always)]
    pub fn try_data_mut(&mut self) -> Option<&mut [u8]> {
        if self.mbuf().refcnt() != 1 {
            return None;
        }
        Some(unsafe {
            std::slice::from_raw_parts_mut(
                self.mbuf().data_ptr(),
                self.mbuf().data_len() as usize,
            )
        })
    }

    /// Mutable data slice without safety checks. Matches DPDK semantics.
    ///
    /// # Safety
    /// For the lifetime of the returned slice, no other reference to these bytes
    /// (from any handle's `data()` or an earlier mutable slice) may be live, even
    /// if not read until later, and no raw-pointer access to them may occur. Debug
    /// builds additionally assert `refcnt == 1`.
    #[inline(always)]
    pub unsafe fn data_mut_force(&mut self) -> &mut [u8] {
        debug_assert!(
            self.mbuf().refcnt() == 1,
            "data_mut_force() on shared mbuf (refcount = {})",
            self.mbuf().refcnt()
        );
        std::slice::from_raw_parts_mut(
            self.mbuf().data_ptr(),
            self.mbuf().data_len() as usize,
        )
    }

    /// Data length.
    #[inline(always)]
    pub fn len(&self) -> u16 {
        self.mbuf().data_len()
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Available headroom (bytes before data_off).
    #[inline(always)]
    pub fn headroom(&self) -> u16 {
        self.mbuf().data_off()
    }

    /// Available tailroom.
    #[inline(always)]
    pub fn tailroom(&self) -> u16 {
        self.mbuf().tailroom()
    }

    /// Prepend `n` bytes in place into headroom and return them for the caller to write.
    ///
    /// Returns `None`, packet unchanged, if shared (`refcount() != 1`) or `n > headroom()`.
    #[inline(always)]
    pub fn prepend(&mut self, n: u16) -> Option<&mut [u8]> {
        if self.mbuf().refcnt() != 1 {
            return None;
        }
        let ptr = self.mbuf_mut().prepend(n)?;
        Some(unsafe { std::slice::from_raw_parts_mut(ptr, n as usize) })
    }

    /// Prepend without sharing checks. Matches DPDK semantics.
    ///
    /// # Safety
    /// For the lifetime of the returned slice, no other reference to the prepended
    /// bytes may be live, no raw-pointer access to them may occur, and no other
    /// handle sharing this mbuf may be in use by DPDK during the call.
    #[inline(always)]
    pub unsafe fn prepend_force(&mut self, n: u16) -> Option<&mut [u8]> {
        let ptr = self.mbuf_mut().prepend(n)?;
        Some(std::slice::from_raw_parts_mut(ptr, n as usize))
    }

    /// Adjust (consume front): increase data_off by n bytes.
    /// The consumed bytes become available as headroom for future prepend.
    /// Returns false if n > data_len.
    ///
    /// # Panics
    /// Panics if refcnt > 1 (shared mbuf). Use is_head_unique() to check first.
    #[inline(always)]
    pub fn adj(&mut self, n: u16) -> bool {
        assert!(
            self.mbuf().refcnt() == 1,
            "adj() called on shared mbuf (refcount = {})",
            self.mbuf().refcnt()
        );
        self.mbuf_mut().adjust(n)
    }

    /// Adjust without refcount check. Matches DPDK semantics.
    ///
    /// # Safety
    /// The header's data_off/data_len/pkt_len change for every handle sharing
    /// it (`share`/`Clone`); none of them may be in use by DPDK (e.g. queued for TX)
    /// during the call, and every holder must expect the new metadata.
    #[inline(always)]
    pub unsafe fn adj_force(&mut self, n: u16) -> bool {
        self.mbuf_mut().adjust(n)
    }

    /// Trim back: decrease data_len by n bytes.
    /// Returns false if n > data_len.
    ///
    /// # Panics
    /// Panics if refcnt > 1 (shared mbuf). Use is_head_unique() to check first.
    #[inline(always)]
    pub fn trim(&mut self, n: u16) -> bool {
        assert!(
            self.mbuf().refcnt() == 1,
            "trim() called on shared mbuf (refcount = {})",
            self.mbuf().refcnt()
        );
        self.mbuf_mut().trim(n)
    }

    /// Trim without refcount check. Matches DPDK semantics.
    ///
    /// # Safety
    /// `data_len` and `pkt_len` change for every handle sharing this mbuf;
    /// none may be in use by DPDK during the call.
    #[inline(always)]
    pub unsafe fn trim_force(&mut self, n: u16) -> bool {
        self.mbuf_mut().trim(n)
    }

    /// Reference count.
    #[inline(always)]
    pub fn refcount(&self) -> u16 {
        self.mbuf().refcnt()
    }

    /// Check if refcount==1.
    #[inline(always)]
    pub fn is_head_unique(&self) -> bool {
        self.refcount() == 1
    }

    /// Share single-segment mbuf: increment refcount, return new Mbuf pointing to same buffer.
    #[inline(always)]
    pub fn share(&mut self) -> Mbuf {
        debug_assert_eq!(self.nb_segs(), 1);
        self.mbuf_mut().refcnt_inc();
        Mbuf {
            mbuf: self.mbuf,
            _marker: PhantomData,
        }
    }

    /// Get the pool this mbuf belongs to.
    #[inline(always)]
    pub fn pool(&self) -> *mut switch_dpdk_sys::rte_mempool {
        self.mbuf().pool
    }

    /// Number of segments (always 1 for valid single-segment mbufs).
    #[inline(always)]
    pub fn nb_segs(&self) -> u16 {
        self.mbuf().nb_segs()
    }

    /// Total packet length.
    #[inline(always)]
    pub fn pkt_len(&self) -> u32 {
        self.mbuf().pkt_len()
    }
}

impl Clone for Mbuf {
    /// Clone increments refcount on this single-segment mbuf.
    #[inline(always)]
    fn clone(&self) -> Self {
        debug_assert_eq!(self.nb_segs(), 1);
        unsafe { (*self.mbuf.as_ptr()).refcnt_inc() };
        Mbuf {
            mbuf: self.mbuf,
            _marker: PhantomData,
        }
    }
}

impl Drop for Mbuf {
    #[inline]
    fn drop(&mut self) {
        unsafe { free_seg(self.mbuf.as_ptr()) };
    }
}

// ============================================================================
// Pool management
// ============================================================================

use std::ffi::CStr;
use switch_dpdk_sys::{
    rte_mempool, rte_mempool_free, rte_mempool_in_use_count, rte_pktmbuf_pool_create_by_ops,
};

#[cfg(feature = "testing")]
pub use test_pool::ensure_eal_init;
#[cfg(feature = "testing")]
use test_pool::create_test_pool;

/// Test-only EAL and pool setup, compiled only with the `testing` feature.
/// `ensure_eal_init` initializes EAL with fixed test arguments; in an application
/// it would make `dpdk-smoltcp`'s `Eal::init` fail, so no port could open.
#[cfg(feature = "testing")]
mod test_pool {
    use super::*;
    use std::ffi::CString;
    use std::sync::LazyLock;
    use std::sync::atomic::{AtomicU32, Ordering};
    use switch_dpdk_sys::{rte_eal_init, rte_pktmbuf_pool_create, rte_socket_id};

    /// EAL's argv strings, built and passed to `rte_eal_init` on first use.
    /// EAL keeps pointers into them after it returns, so they live for the
    /// whole process. Holding them in a static keeps them reachable for
    /// LeakSanitizer, which reports a `Box::leak`ed copy as a leak at exit.
    static EAL_ARGS: LazyLock<Vec<CString>> = LazyLock::new(|| {
        let cpu = switch_dpdk_sys::only_allowed_cpu().unwrap_or_else(|error| panic!("{error}"));
        let lcores = format!("--lcores=0@{cpu}");
        let args = ["test", "--no-pci", "--no-huge", lcores.as_str()]
            .into_iter()
            .map(|arg| CString::new(arg).unwrap())
            .collect::<Vec<_>>();
        // EAL's argument parsing may rewrite the argv array but does not
        // write through these string pointers.
        let mut argv: Vec<*mut std::ffi::c_char> =
            args.iter().map(|arg| arg.as_ptr().cast_mut()).collect();
        let ret = unsafe { rte_eal_init(argv.len() as i32, argv.as_mut_ptr()) };
        assert!(ret >= 0, "EAL init failed with code {}", ret);
        args
    });

    /// Ensure DPDK EAL is initialized. Safe to call multiple times.
    pub fn ensure_eal_init() {
        LazyLock::force(&EAL_ARGS);
    }

    static POOL_COUNTER: AtomicU32 = AtomicU32::new(0);

    /// Create a new DPDK mempool with a unique name. `data_room` includes headroom.
    pub(super) fn create_test_pool(size: u32, data_room: u16) -> *mut rte_mempool {
        ensure_eal_init();
        let id = POOL_COUNTER.fetch_add(1, Ordering::Relaxed);
        let pool_name = CString::new(format!("test_pool_{}", id)).unwrap();
        let cache_size = 256u32.min(size / 2);
        let pool = unsafe {
            rte_pktmbuf_pool_create(
                pool_name.as_ptr(),
                size,
                cache_size,
                8, // priv_size: 8 bytes for cache pointer
                data_room,
                rte_socket_id() as i32,
            )
        };
        assert!(!pool.is_null(), "Pool creation failed for pool_{} with size {}", id, size);
        pool
    }
}

/// One packet-buffer pool, as a `PortConfig` field.
#[derive(Debug, Clone, Copy)]
pub struct PoolConfig<'a> {
    /// Pool name, unique in the process.
    pub name: &'a CStr,
    /// Number of buffers.
    pub count: u32,
    /// Per-CPU cache size. Must be nonzero.
    pub cache_size: u32,
    /// Bytes per buffer, DPDK's headroom (`RTE_PKTMBUF_HEADROOM`) included.
    pub data_room_size: u16,
    /// NUMA socket, or -1 for DPDK's SOCKET_ID_ANY.
    pub socket_id: i32,
}

/// Why a pool could not be created.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoolCreateError {
    /// `cache_size` is 0.
    CacheDisabled,
    /// `data_room_size` is smaller than DPDK's headroom.
    DataRoomTooSmall { provided: u16, minimum: u16 },
    /// DPDK could not create the pool, for example a name already used in this process or
    /// not enough memory.
    Dpdk { errno: i32 },
    /// The pool has no cache for the EAL thread.
    OwnerCacheUnavailable { lcore_id: u32 },
}

impl std::fmt::Display for PoolCreateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CacheDisabled => f.write_str("switch allocation requires a nonzero pool cache"),
            Self::DataRoomTooSmall { provided, minimum } => write!(
                f,
                "pool data room {provided} is smaller than DPDK headroom {minimum}"
            ),
            Self::Dpdk { errno } => {
                write!(f, "rte_pktmbuf_pool_create_by_ops failed with rte_errno {errno}")
            }
            Self::OwnerCacheUnavailable { lcore_id } => {
                write!(f, "pool cache unavailable for owner lcore {lcore_id}")
            }
        }
    }
}

impl std::error::Error for PoolCreateError {}

/// RAII wrapper for a DPDK mempool. Dropped with mbufs still in use, it keeps the pool's
/// backing (and so every outstanding mbuf) alive for the rest of the process and reports
/// the count on stderr; it never frees backing that an mbuf still points into.
pub struct PoolManager {
    pool: *mut rte_mempool,
    cache: *mut switch_dpdk_sys::rte_mempool_cache,
    /// Cache is lcore-local, so PoolManager must not cross threads.
    /// Raw pointers already make this !Send/!Sync, but be explicit.
    _marker: PhantomData<*const ()>,
}

impl PoolManager {
    /// Create a pool using already initialized EAL and the calling owner's cache.
    ///
    /// The eight-byte private cache slot is initialized on every object before
    /// returning. DPDK validates count, cache limits, name and NUMA allocation;
    /// its creation failures retain the actual `rte_errno`.
    ///
    /// # Safety
    /// EAL must already be initialized and the calling thread must have a valid,
    /// stable DPDK lcore identity established by the existing EAL owner. Keep EAL
    /// and that owner identity alive until this pool and every mbuf from it are
    /// finished. This constructor does not initialize EAL or register a thread.
    /// All allocations, frees and cache access must remain on that owner thread
    /// with that same lcore identity: the pool's backing ring is
    /// single-producer/single-consumer (`ring_sp_sc`), so a get or put from any
    /// other thread, including a PMD or EAL thread, corrupts it.
    /// This pool must outlive every mbuf allocated from it, including mbufs handed
    /// to DPDK. Do not clean up EAL or unregister the owner while resources remain.
    /// Use this pool only for direct, uniquely owned, single-segment packets
    /// (`refcnt == 1`, `nb_segs == 1`, `next == NULL`) without external backing.
    /// Do not use indirect attachments, clones, sharing or chains with this pool.
    /// The general PoolManager/Mbuf APIs do not enforce these restrictions;
    /// callers must preserve them through all Rust and DPDK operations.
    pub unsafe fn new_production(config: PoolConfig<'_>) -> Result<Self, PoolCreateError> {
        Self::create(config)
    }

    /// Create a pool like `new_production` whose mbufs may be shared.
    ///
    /// # Safety
    /// `new_production`'s contract applies with exactly one change: `share`
    /// (refcount > 1) is allowed. Mbufs stay direct and single-segment: no
    /// chains, indirect attachments or external backing. They are freed only by
    /// the refcount-aware single-segment free (`switch_pktmbuf_free_seg`) or a
    /// PMD's standard free, never by `switch_pktmbuf_free_minimal`.
    pub unsafe fn new_shared(config: PoolConfig<'_>) -> Result<Self, PoolCreateError> {
        Self::create(config)
    }

    unsafe fn create(config: PoolConfig<'_>) -> Result<Self, PoolCreateError> {
        if config.cache_size == 0 {
            return Err(PoolCreateError::CacheDisabled);
        }
        let minimum = switch_dpdk_sys::RTE_PKTMBUF_HEADROOM as u16;
        if config.data_room_size < minimum {
            return Err(PoolCreateError::DataRoomTooSmall {
                provided: config.data_room_size,
                minimum,
            });
        }

        // Single-producer/single-consumer backing ring: every get and put, cache
        // refill and flush included, runs on the owner thread (see # Safety).
        // DPDK always builds ring_sp_sc; an unknown name fails with EINVAL.
        let pool = rte_pktmbuf_pool_create_by_ops(
            config.name.as_ptr(),
            config.count,
            config.cache_size,
            8,
            config.data_room_size,
            config.socket_id,
            c"ring_sp_sc".as_ptr(),
        );
        if pool.is_null() {
            return Err(PoolCreateError::Dpdk {
                errno: switch_dpdk_sys::switch_errno(),
            });
        }

        let cache = switch_dpdk_sys::switch_get_pool_cache(pool);
        if cache.is_null() {
            let lcore_id = switch_dpdk_sys::switch_lcore_id();
            rte_mempool_free(pool);
            return Err(PoolCreateError::OwnerCacheUnavailable { lcore_id });
        }
        switch_dpdk_sys::switch_pool_init_cache_ptrs(pool, cache);
        Ok(Self {
            pool,
            cache,
            _marker: PhantomData,
        })
    }

    /// Create a test pool with the given size, initializing EAL with test
    /// arguments if needed. Only with the `testing` feature.
    #[cfg(feature = "testing")]
    pub fn new(size: u32) -> Self {
        Self::with_data_room(size, switch_dpdk_sys::RTE_MBUF_DEFAULT_BUF_SIZE as u16)
    }

    /// Test pool whose mbufs have `data_room` bytes, headroom included.
    #[cfg(feature = "testing")]
    fn with_data_room(size: u32, data_room: u16) -> Self {
        let pool = create_test_pool(size, data_room);

        let cache = unsafe { switch_dpdk_sys::switch_get_pool_cache(pool) };

        // If cache retrieval failed, free the pool before panicking
        if cache.is_null() {
            unsafe { rte_mempool_free(pool) };
            panic!("Failed to get mempool cache");
        }

        // Pre-set cache pointer on all mbufs in pool.
        // This means alloc path doesn't need to touch priv_data.
        unsafe { switch_dpdk_sys::switch_pool_init_cache_ptrs(pool, cache) };

        Self { pool, cache, _marker: PhantomData }
    }

    /// Get the raw pool pointer.
    #[inline]
    pub fn pool(&self) -> *mut rte_mempool {
        self.pool
    }

    /// Get the precomputed cache pointer for fast alloc.
    #[inline]
    pub fn cache(&self) -> *mut switch_dpdk_sys::rte_mempool_cache {
        self.cache
    }

    /// Pop a raw mbuf from this pool's per-lcore cache without resetting metadata fields.
    ///
    /// # Safety
    /// Callers must initialize `next`, `data_off`, `data_len`, `pkt_len`, `nb_segs`,
    /// `ol_flags`, and `tx_offload` before exposing the mbuf.
    #[inline(always)]
    pub unsafe fn alloc_raw(&self) -> Option<NonNull<rte_mbuf>> {
        NonNull::new(switch_dpdk_sys::alloc_raw_fast(self.pool, self.cache))
    }

    /// Allocate an mbuf from this pool.
    #[inline(always)]
    pub fn alloc(&self) -> Option<Mbuf> {
        let mbuf = unsafe { switch_dpdk_sys::alloc_fast(self.pool, self.cache) };
        NonNull::new(mbuf).map(|p| unsafe { Mbuf::from_raw(p) })
    }

    /// Allocate an mbuf with initial data length. Returns None if len exceeds available space.
    #[inline(always)]
    pub fn alloc_with_len(&self, len: u16) -> Option<Mbuf> {
        let headroom = switch_dpdk_sys::RTE_PKTMBUF_HEADROOM as u16;
        let p = unsafe { self.alloc_raw()? };
        unsafe {
            let m = &mut *p.as_ptr();
            if len > m.buf_len().saturating_sub(headroom) {
                switch_dpdk_sys::free_minimal(p.as_ptr());
                return None;
            }
            m.set_next(std::ptr::null_mut());
            m.set_data_off(headroom);
            m.set_data_len(len);
            m.set_pkt_len(u32::from(len));
            m.set_nb_segs(1);
            m.set_ol_flags(0);
            m.set_tx_offload(0);
            Some(Mbuf::from_raw(p))
        }
    }

    /// Number of buffers currently in use.
    #[inline]
    pub fn in_use_count(&self) -> u32 {
        unsafe { rte_mempool_in_use_count(self.pool) }
    }

    /// Buffers this lcore can allocate now: the pool's backing store plus this pool's
    /// cache. Cheaper than `in_use_count`, which walks every lcore's cache.
    #[inline]
    pub fn free_count(&self) -> u32 {
        // SAFETY: `pool` is live and `cache` is its cache on this lcore while self lives.
        unsafe { switch_dpdk_sys::switch_mempool_free_count(self.pool, self.cache) }
    }
}

impl Drop for PoolManager {
    fn drop(&mut self) {
        let in_use = self.in_use_count();
        if in_use == 0 {
            // SAFETY: no mbuf is out, and the single owner cannot allocate between the
            // check and the free.
            unsafe { rte_mempool_free(self.pool) };
        } else {
            use std::io::Write;
            let _ = writeln!(
                std::io::stderr(),
                "switch retained pool backing with {in_use} buffers still in use"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use switch_dpdk_sys::RTE_PKTMBUF_HEADROOM;

    /// After the owner was dropped with `survivor` out: the survivor's bytes are intact,
    /// it frees into the retained backing, and every object comes back exactly once.
    fn return_survivor_to_retained_backing(
        survivor: Mbuf,
        backing: *mut rte_mempool,
        cache: *mut switch_dpdk_sys::rte_mempool_cache,
        count: u32,
    ) {
        use switch_dpdk_sys::{dpdk_raw_pktmbuf_alloc, dpdk_raw_pktmbuf_free};
        assert_eq!(survivor.data(), b"live");
        assert_eq!(unsafe { rte_mempool_in_use_count(backing) }, 1);
        let returned = survivor.as_ptr();
        drop(survivor);
        assert_eq!(unsafe { rte_mempool_in_use_count(backing) }, 0);
        let objects: Vec<_> = (0..count)
            .map(|_| unsafe { dpdk_raw_pktmbuf_alloc(backing) })
            .collect();
        assert!(objects.iter().all(|object| !object.is_null()));
        assert_eq!(objects.iter().collect::<std::collections::HashSet<_>>().len(), objects.len());
        assert!(objects.contains(&returned));
        assert!(unsafe { dpdk_raw_pktmbuf_alloc(backing) }.is_null());
        for object in objects {
            unsafe { dpdk_raw_pktmbuf_free(object) };
        }
        unsafe { switch_dpdk_sys::switch_mempool_cache_flush(cache, backing) };
        unsafe { rte_mempool_free(backing) };
    }

    #[switch_test_support::pinned_test]
    fn dropping_pool_with_live_mbuf_retains_backing() {
        let pool = PoolManager::new(63);
        let (backing, cache) = (pool.pool(), pool.cache());
        let mut survivor = pool.alloc_with_len(4).unwrap();
        survivor.data_mut().copy_from_slice(b"live");
        drop(pool);
        return_survivor_to_retained_backing(survivor, backing, cache, 63);
    }

    #[switch_test_support::pinned_test]
    fn dropping_pool_with_live_mbuf_while_unwinding_keeps_the_original_panic() {
        let mut survivor = None;
        let (mut backing, mut cache) = (std::ptr::null_mut(), std::ptr::null_mut());
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let pool = PoolManager::new(63);
            (backing, cache) = (pool.pool(), pool.cache());
            let mut packet = pool.alloc_with_len(4).unwrap();
            packet.data_mut().copy_from_slice(b"live");
            survivor = Some(packet);
            panic!("original panic");
        }))
        .expect_err("the original panic reaches the caller");
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"original panic"));
        return_survivor_to_retained_backing(survivor.unwrap(), backing, cache, 63);
    }

    #[switch_test_support::pinned_test]
    fn test_basic_alloc() {
        let pool = PoolManager::new(256);
        let mbuf = pool.alloc().unwrap();
        assert_eq!(mbuf.len(), 0);
        assert_eq!(mbuf.refcount(), 1);
        assert_eq!(mbuf.headroom(), RTE_PKTMBUF_HEADROOM as u16);
    }

    #[switch_test_support::pinned_test]
    fn test_alloc_with_len() {
        let pool = PoolManager::new(256);
        let mbuf = pool.alloc_with_len(100).unwrap();
        assert_eq!(mbuf.len(), 100);
        assert_eq!(mbuf.refcount(), 1);
    }

    #[switch_test_support::pinned_test]
    fn test_share() {
        let pool = PoolManager::new(256);
        let mut mbuf = pool.alloc_with_len(100).unwrap();
        assert_eq!(mbuf.refcount(), 1);

        let clone = mbuf.share();
        assert_eq!(mbuf.refcount(), 2);
        assert_eq!(clone.refcount(), 2);

        drop(clone);
        assert_eq!(mbuf.refcount(), 1);
    }

    #[switch_test_support::pinned_test]
    fn test_prepend() {
        let pool = PoolManager::new(256);
        let mut mbuf = pool.alloc_with_len(100).unwrap();
        mbuf.data_mut().fill(0xDD);

        let hdr = mbuf.prepend(20).expect("Should prepend");
        hdr.fill(0xAA);

        assert_eq!(mbuf.len(), 120);
        let data = mbuf.data();
        assert!(data[0..20].iter().all(|&b| b == 0xAA));
        assert!(data[20..120].iter().all(|&b| b == 0xDD));
    }

    #[switch_test_support::pinned_test]
    fn test_adj() {
        let pool = PoolManager::new(256);
        let mut mbuf = pool.alloc_with_len(100).unwrap();
        let initial_headroom = mbuf.headroom();

        // Consume 20 bytes from front
        assert!(mbuf.adj(20));
        assert_eq!(mbuf.len(), 80);
        assert_eq!(mbuf.headroom(), initial_headroom + 20);

        // Can now prepend into the consumed space
        let hdr = mbuf.prepend(20).expect("Should prepend into consumed space");
        hdr.fill(0xAA);
        assert_eq!(mbuf.len(), 100);
    }

    #[switch_test_support::pinned_test]
    fn test_trim() {
        let pool = PoolManager::new(256);
        let mut mbuf = pool.alloc_with_len(100).unwrap();

        assert!(mbuf.trim(20));
        assert_eq!(mbuf.len(), 80);
    }

    #[switch_test_support::pinned_test]
    fn test_buffers_freed_on_drop() {
        let pool = PoolManager::new(16);
        for i in 0..1000 {
            let mbuf = pool.alloc_with_len(100)
                .unwrap_or_else(|| panic!("pool exhausted at iteration {}", i));
            drop(mbuf);
        }
    }

    #[switch_test_support::pinned_test]
    fn test_shared_buffers_freed_correctly() {
        let pool = PoolManager::new(16);
        for i in 0..1000 {
            let mut mbuf = pool.alloc_with_len(100)
                .unwrap_or_else(|| panic!("pool exhausted at iteration {} (alloc)", i));
            let clone = mbuf.share();
            drop(mbuf);
            drop(clone);
        }
    }

    /// Exactly-once return proof. `in_use_count() == 0` cannot see a double return:
    /// DPDK caps the available count at the pool size. Allocating until empty
    /// yields more than `size` buffers, or a repeated address, after one.
    fn assert_pool_returned_exactly_once(pool: &PoolManager, size: u32) {
        let mut held = Vec::with_capacity(size as usize);
        while let Some(m) = pool.alloc() {
            held.push(m);
            if held.len() > size as usize {
                break;
            }
        }
        let mut addrs: Vec<usize> = held.iter().map(|m| m.as_ptr() as usize).collect();
        addrs.sort_unstable();
        addrs.dedup();
        if held.len() != size as usize || addrs.len() != held.len() {
            let (count, distinct) = (held.len(), addrs.len());
            std::mem::forget(held);
            panic!("pool handed out {count} buffers ({distinct} distinct), size {size}");
        }
    }

    // ========================================================================
    // Mutation safety tests (Rc-style refcount enforcement)
    // ========================================================================

    #[switch_test_support::pinned_test]
    #[should_panic(expected = "data_mut() called on shared mbuf")]
    fn test_data_mut_panics_on_shared() {
        let pool = PoolManager::new(256);
        let mut mbuf = pool.alloc_with_len(100).unwrap();
        let _shared = mbuf.share();
        let _ = mbuf.data_mut(); // refcnt = 2, should panic
    }

    #[switch_test_support::pinned_test]
    fn test_try_data_mut_returns_none_on_shared() {
        let pool = PoolManager::new(256);
        let mut mbuf = pool.alloc_with_len(100).unwrap();
        let _shared = mbuf.share();
        assert!(mbuf.try_data_mut().is_none());
    }

    #[switch_test_support::pinned_test]
    fn test_data_mut_works_after_unshare() {
        let pool = PoolManager::new(256);
        let mut mbuf = pool.alloc_with_len(100).unwrap();
        {
            let shared = mbuf.share();
            drop(shared);
        }
        // refcnt back to 1
        mbuf.data_mut().fill(0xAA);
    }

    #[switch_test_support::pinned_test]
    #[should_panic(expected = "adj() called on shared mbuf")]
    fn test_adj_panics_on_shared() {
        let pool = PoolManager::new(256);
        let mut mbuf = pool.alloc_with_len(100).unwrap();
        let _shared = mbuf.share();
        let _ = mbuf.adj(10); // refcnt = 2, should panic
    }

    #[switch_test_support::pinned_test]
    #[should_panic(expected = "trim() called on shared mbuf")]
    fn test_trim_panics_on_shared() {
        let pool = PoolManager::new(256);
        let mut mbuf = pool.alloc_with_len(100).unwrap();
        let _shared = mbuf.share();
        let _ = mbuf.trim(10); // refcnt = 2, should panic
    }

    #[switch_test_support::pinned_test]
    fn test_force_variants_on_unique_direct_mbuf() {
        let pool = PoolManager::new(256);
        let mut mbuf = pool.alloc_with_len(100).unwrap();
        let headroom = mbuf.headroom();

        unsafe { mbuf.data_mut_force() }.fill(0xDD);
        assert!(unsafe { mbuf.adj_force(10) });
        assert_eq!((mbuf.headroom(), mbuf.len()), (headroom + 10, 90));
        unsafe { mbuf.prepend_force(30) }.unwrap().fill(0xAA);
        assert_eq!((mbuf.headroom(), mbuf.len()), (headroom - 20, 120));
        assert!(unsafe { mbuf.trim_force(5) });
        assert_eq!((mbuf.len(), mbuf.pkt_len()), (115, 115));
        assert!(unsafe { mbuf.prepend_force(headroom) }.is_none());
        assert!(!unsafe { mbuf.adj_force(116) });
        assert!(!unsafe { mbuf.trim_force(116) });

        let data = mbuf.data();
        assert_eq!(data.len(), 115);
        assert!(data[..30].iter().all(|&b| b == 0xAA));
        assert!(data[30..].iter().all(|&b| b == 0xDD));
        drop(mbuf);
        assert_pool_returned_exactly_once(&pool, 256);
    }
}
