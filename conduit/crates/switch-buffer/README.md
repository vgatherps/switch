# switch-buffer

DPDK packet buffers (mbufs) and their pools, wrapped for the Stack in `dpdk-smoltcp`. Applications do not use it directly.

Its reference is the API documentation (`make docs`). How tests are organized is in [docs/contributing/testing.md](../../../docs/contributing/testing.md).

## Build and test

Needs DPDK 25.11.3 (the Docker image on macOS). Every test claims EAL on the one CPU the process may run on: run under `taskset -c N` or in the Docker image.

```sh
make test-buffer    # cargo test -p switch-buffer -- --test-threads=1
```

The test helpers (`ensure_eal_init`, `PoolManager::new`) exist only with the `testing` feature, which this crate's own tests enable.
