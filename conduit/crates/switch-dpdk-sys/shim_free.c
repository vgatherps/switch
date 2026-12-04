// Free operations - single-segment and minimal
//
// All paths use musttail for clean CFG. Functions tail-call each other
// so they must stay in the same compilation unit.

#include "shim_common.h"

//=============================================================================
// Forward declarations (musttail chain)
//=============================================================================

static void switch_pktmbuf_free_direct_check(struct rte_mbuf *m);
static void switch_pktmbuf_pool_put(struct rte_mbuf *m);
static void switch_pktmbuf_pool_put_flush(struct rte_mbuf *m);
static void switch_pktmbuf_free_slow(struct rte_mbuf *m);
static void switch_pktmbuf_free_minimal_flush(struct rte_mbuf *m);

//=============================================================================
// Single-segment free
//=============================================================================

__attribute__((nonnull(1))) void switch_pktmbuf_free_seg(struct rte_mbuf *m) {
  if (switch_refcnt_dec_check(m)) {
    MUSTTAIL return switch_pktmbuf_free_direct_check(m);
  }
}

__attribute__((noinline)) static void
switch_pktmbuf_free_direct_check(struct rte_mbuf *m) {
  if (__builtin_expect(RTE_MBUF_DIRECT(m), 1)) {
    MUSTTAIL return switch_pktmbuf_pool_put(m);
  }
  MUSTTAIL return switch_pktmbuf_free_slow(m);
}

__attribute__((noinline)) static void
switch_pktmbuf_pool_put(struct rte_mbuf *m) {
  m->nb_segs = 1;
  struct rte_mempool_cache *cache = switch_cache_get_fast(m);
  if (switch_cache_try_put(cache, m)) {
    return;
  }
  MUSTTAIL return switch_pktmbuf_pool_put_flush(m);
}

__attribute__((noinline)) static void
switch_pktmbuf_pool_put_flush(struct rte_mbuf *m) {
  struct rte_mempool_cache *cache = switch_cache_get_fast(m);
  switch_cache_flush_and_put(cache, m);
}

__attribute__((noinline)) static void
switch_pktmbuf_free_slow(struct rte_mbuf *m) {
  m = rte_pktmbuf_prefree_seg(m);
  if (m != NULL) {
    MUSTTAIL return switch_pktmbuf_pool_put(m);
  }
}

//=============================================================================
// Minimal free (skips refcount/chain/indirect checks)
//=============================================================================

__attribute__((nonnull(1))) void
switch_pktmbuf_free_minimal(struct rte_mbuf *m) {
  ASSUME(m != NULL);
  ASSUME(m->refcnt == 1);
  ASSUME(m->nb_segs == 1);
  ASSUME(m->next == NULL);
  ASSUME(RTE_MBUF_DIRECT(m));
  ASSUME(!RTE_MBUF_HAS_EXTBUF(m));
  struct rte_mempool_cache *cache = switch_cache_get_fast(m);
  if (switch_cache_try_put(cache, m)) {
    return;
  }
  MUSTTAIL return switch_pktmbuf_free_minimal_flush(m);
}

__attribute__((noinline)) static void
switch_pktmbuf_free_minimal_flush(struct rte_mbuf *m) {
  struct rte_mempool_cache *cache = switch_cache_get_fast(m);
  switch_cache_flush_and_put(cache, m);
}

//=============================================================================
// Cold slow paths exported for Rust-inlined hot cache fast paths
//=============================================================================

__attribute__((noinline, cold, nonnull(1, 2))) void
switch_pktmbuf_cache_flush_and_put(struct rte_mempool_cache *cache,
                                   struct rte_mbuf *m) {
  switch_cache_flush_and_put(cache, m);
}

__attribute__((noinline, cold, nonnull(1))) void
switch_pktmbuf_free_seg_slow(struct rte_mbuf *m) {
  m = rte_pktmbuf_prefree_seg(m);
  if (m != NULL) {
    MUSTTAIL return switch_pktmbuf_pool_put(m);
  }
}
