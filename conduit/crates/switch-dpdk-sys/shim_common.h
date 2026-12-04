// Common macros and inline helpers for switch shim
//
// DESIGN: Tail Call CFG Control
//
// 1. ALWAYS-INLINE HELPERS - do actual computation, no slow calls
// 2. TAIL-CALLABLE FUNCTIONS - manage CFG via MUSTTAIL, never call-and-return

#ifndef SWITCH_SHIM_COMMON_H
#define SWITCH_SHIM_COMMON_H

#include <rte_config.h>
#ifdef RTE_MBUF_REFCNT_ATOMIC
#error "switch requires DPDK built with -Dmbuf_refcnt_atomic=false"
#endif

#include <rte_lcore.h>
#include <rte_mbuf.h>
#include <rte_mempool.h>
#include <stdio.h>
#include <stdlib.h>

//=============================================================================
// Macros
//=============================================================================

#if !defined(SWITCH_ASSUME_CHECKED)
#define ASSUME(cond)                                                           \
  do {                                                                         \
    if (!(cond))                                                               \
      __builtin_unreachable();                                                 \
  } while (0)
#else
#define ASSUME(cond)                                                           \
  do {                                                                         \
    if (!(cond)) {                                                             \
      fprintf(stderr, "ASSUME failed: %s at %s:%d\n", #cond, __FILE__,         \
              __LINE__);                                                       \
      abort();                                                                 \
    }                                                                          \
  } while (0)
#endif

#if defined(__clang__)
#define MUSTTAIL [[clang::musttail]]
#else
#define MUSTTAIL
#endif

//=============================================================================
// Refcount helpers
//=============================================================================

// Returns true if was last ref (should free), false otherwise (decremented)
__attribute__((always_inline)) static inline bool
switch_refcnt_dec_check(struct rte_mbuf *m) {
  ASSUME(m != NULL);
  uint16_t refcnt = m->refcnt;
  ASSUME(refcnt >= 1);
  refcnt -= 1;
  if (__builtin_expect(refcnt == 0, 1)) {
    return true;
  }
  m->refcnt = refcnt;
  return false;
}

//=============================================================================
// Cache helpers
//=============================================================================

// Get cache from priv_data (first 8 bytes after rte_mbuf struct)
__attribute__((always_inline)) static inline struct rte_mempool_cache *
switch_cache_get_fast(struct rte_mbuf *m) {
  ASSUME(m != NULL);
  struct rte_mempool_cache *cache =
      *(struct rte_mempool_cache **)((char *)m + sizeof(struct rte_mbuf));
  ASSUME(cache != NULL);
  return cache;
}

// Try to put mbuf into cache. Returns true on success.
// Clears m->next only on success (flush path needs it).
__attribute__((always_inline)) static inline bool
switch_cache_try_put(struct rte_mempool_cache *cache, struct rte_mbuf *m) {
  ASSUME(cache != NULL);
  ASSUME(m != NULL);
  ASSUME(cache->flushthresh > 0);
  if (__builtin_expect(cache->len < cache->flushthresh, 1)) {
    m->next = NULL;
    cache->objs[cache->len++] = m;
    return true;
  }
  return false;
}

// Flush excess entries from cache and put mbuf at the top of the warm cache. Cold path.
__attribute__((noinline)) static inline void
switch_cache_flush_and_put(struct rte_mempool_cache *cache, struct rte_mbuf *m) {
  ASSUME(cache != NULL);
  ASSUME(m != NULL);
  ASSUME(m->pool != NULL);
  if (__builtin_expect(cache->len > cache->size && cache->size > 1, 1)) {
    uint32_t keep =
        (cache->size + 1 < cache->flushthresh) ? cache->size : (cache->size - 1);
    uint32_t to_flush = cache->len - keep;
    rte_mempool_ops_enqueue_bulk(m->pool, &cache->objs[keep], to_flush);
    m->next = NULL;
    cache->objs[keep] = m;
    cache->len = keep + 1;
  } else {
    if (cache->len > 0) {
      rte_mempool_ops_enqueue_bulk(m->pool, cache->objs, cache->len);
    }
    m->next = NULL;
    cache->objs[0] = m;
    cache->len = 1;
  }
}

#endif // SWITCH_SHIM_COMMON_H
