use criterion::{black_box, criterion_group, criterion_main, Criterion};
use switch_buffer::PoolManager;
use switch_dpdk_sys::{dpdk_raw_pktmbuf_alloc, dpdk_raw_pktmbuf_free};

fn bench_mbuf_alloc(c: &mut Criterion) {
    let pool = PoolManager::new(4096);
    c.bench_function("mbuf_alloc", |b| {
        b.iter(|| {
            let mbuf = pool.alloc_with_len(1400).unwrap();
            black_box(&mbuf);
        })
    });
}

fn bench_prepend(c: &mut Criterion) {
    let pool = PoolManager::new(4096);
    c.bench_function("prepend_20", |b| {
        b.iter_batched(
            || pool.alloc_with_len(1400).unwrap(),
            |mut mbuf| {
                let hdr = mbuf.prepend(20).unwrap();
                hdr.fill(0);
                black_box(&mbuf);
            },
            criterion::BatchSize::PerIteration,
        )
    });
}

fn bench_share(c: &mut Criterion) {
    let pool = PoolManager::new(4096);
    c.bench_function("share", |b| {
        let mut mbuf = pool.alloc_with_len(1400).unwrap();
        b.iter(|| {
            let shared = mbuf.share();
            black_box(&shared);
        });
        drop(mbuf);
    });
}

fn bench_adj(c: &mut Criterion) {
    let pool = PoolManager::new(4096);
    c.bench_function("adj", |b| {
        let mut mbuf = pool.alloc_with_len(1400).unwrap();
        let mbuf_ptr = mbuf.as_ptr();
        b.iter(|| {
            mbuf.adj(100);
            black_box(mbuf.len());
            unsafe {
                (*mbuf_ptr).set_data_off(128); // RTE_PKTMBUF_HEADROOM
                (*mbuf_ptr).set_data_len(1400);
                (*mbuf_ptr).set_pkt_len(1400);
            }
        });
        drop(mbuf);
    });
}

fn bench_trim(c: &mut Criterion) {
    let pool = PoolManager::new(4096);
    c.bench_function("trim", |b| {
        let mut mbuf = pool.alloc_with_len(1400).unwrap();
        let mbuf_ptr = mbuf.as_ptr();
        b.iter(|| {
            mbuf.trim(100);
            black_box(mbuf.len());
            unsafe {
                (*mbuf_ptr).set_data_len(1400);
                (*mbuf_ptr).set_pkt_len(1400);
            }
        });
        drop(mbuf);
    });
}

fn bench_refcount(c: &mut Criterion) {
    let pool = PoolManager::new(4096);
    c.bench_function("refcount", |b| {
        let mbuf = pool.alloc_with_len(1400).unwrap();
        b.iter(|| black_box(mbuf.refcount()));
        drop(mbuf);
    });
}

// Isolate alloc vs free performance
fn bench_alloc_free_isolation(c: &mut Criterion) {
    let pool = PoolManager::new(4096);
    let mp = pool.pool();
    let cache = pool.cache();

    let mut group = c.benchmark_group("isolation");

    group.bench_function("switch_alloc_dpdk_free", |b| {
        b.iter(|| unsafe {
            let m = switch_dpdk_sys::alloc_fast(mp, cache);
            black_box(m);
            dpdk_raw_pktmbuf_free(m);
        })
    });

    group.bench_function("dpdk_alloc_switch_free", |b| {
        b.iter(|| unsafe {
            let m = dpdk_raw_pktmbuf_alloc(mp);
            black_box(m);
            switch_dpdk_sys::free_seg(m);
        })
    });

    group.bench_function("switch_both", |b| {
        b.iter(|| unsafe {
            let m = switch_dpdk_sys::alloc_fast(mp, cache);
            black_box(m);
            switch_dpdk_sys::free_seg(m);
        })
    });

    group.bench_function("dpdk_both", |b| {
        b.iter(|| unsafe {
            let m = dpdk_raw_pktmbuf_alloc(mp);
            black_box(m);
            dpdk_raw_pktmbuf_free(m);
        })
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_mbuf_alloc,
    bench_prepend,
    bench_share,
    bench_adj,
    bench_trim,
    bench_refcount,
);

criterion_group!(comparison, bench_alloc_free_isolation);

criterion_main!(benches, comparison);
