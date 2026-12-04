//! Tests for shared buffer behavior.
//!
//! Mutation safety model (single-segment direct mbufs):
//! - share() increments refcount, both views point to same mbuf
//! - data_mut(): requires refcnt==1 (panics otherwise)
//! - prepend(): writes in place only when refcnt==1 and headroom suffices; returns None otherwise
//! - adj/trim: require refcnt==1 (panics otherwise)

mod common;

use common::assert_returned_exactly_once;
use switch_buffer::PoolManager;

// DPDK provides RTE_PKTMBUF_HEADROOM (128 bytes)
const DPDK_HEADROOM: u16 = 128;

#[switch_test_support::pinned_test]
fn test_shared_prepend_returns_none() {
    let pool = PoolManager::new(256);
    let mut mbuf = pool.alloc_with_len(100).unwrap();
    mbuf.data_mut().fill(0xAA);
    let old_head = mbuf.as_ptr();

    let clone = mbuf.share();

    assert!(mbuf.prepend(20).is_none());
    assert_eq!(mbuf.as_ptr(), old_head);
    assert_eq!((mbuf.headroom(), mbuf.len(), mbuf.pkt_len()), (DPDK_HEADROOM, 100, 100));
    assert_eq!((clone.nb_segs(), clone.refcount()), (1, 2));
    assert!(clone.data().iter().all(|&b| b == 0xAA));

    drop(mbuf);
    assert_eq!(clone.refcount(), 1);
    drop(clone);
    assert_returned_exactly_once(&pool, 256);
}

#[switch_test_support::pinned_test]
fn test_clone_trait_increments_refcount() {
    let pool = PoolManager::new(256);
    let mbuf = pool.alloc_with_len(100).unwrap();
    let clone = mbuf.clone();
    assert_eq!(mbuf.refcount(), 2);
    assert_eq!(clone.refcount(), 2);
    drop((mbuf, clone));
    assert_eq!(pool.in_use_count(), 0);
}

#[switch_test_support::pinned_test]
fn test_insufficient_headroom() {
    let pool = PoolManager::new(256);
    let mut mbuf = pool.alloc_with_len(100).unwrap();
    mbuf.data_mut().fill(0xDD);
    let old_head = mbuf.as_ptr();

    // DPDK has 128 bytes headroom; 150 bytes does not fit in a single segment.
    assert!(mbuf.prepend(150).is_none());
    assert_eq!(mbuf.as_ptr(), old_head);
    assert_eq!((mbuf.headroom(), mbuf.len(), mbuf.pkt_len()), (DPDK_HEADROOM, 100, 100));
    assert_eq!((mbuf.nb_segs(), mbuf.refcount()), (1, 1));
    assert!(mbuf.data().iter().all(|&b| b == 0xDD));
    drop(mbuf);
    assert_returned_exactly_once(&pool, 256);
}

