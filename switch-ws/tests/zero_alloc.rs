//! Proves zero heap allocations on the steady-state `switch-ws` + `switch-net` + `switch-runtime`
//! hot path over masked client frames and unmasked server frames.
//!
//! Uses a `#[global_allocator]` counting wrapper around `System` and drives a live `connect_ws`
//! client and `accept_ws` server on two DPDK `RingPort`-linked `Net`s inside a `switch-runtime`
//! loop, asserting 0 heap allocations across steady-state Text/Binary echo round-trips and
//! non-blocking `poll_control` / `try_recv` turns.

#![cfg(all(target_os = "linux", not(miri)))]

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::Poll;

use dpdk_smoltcp::{Eal, Stack, StackConfig, frame_reserve, rx_reserve};
use switch_net::{IpEndpoint, IpListenEndpoint, Net, NetConfig, NetHandle, TcpListener, tcp};
use switch_runtime::{Runtime, yield_now};
use switch_test_kit::pair::{self, BUDGET, Side, T0, assert_lossless};
use switch_test_kit::ring_port::RingPort;
use switch_test_kit::with_eal;
use switch_ws::Limits;
use switch_ws::net::{accept_ws, connect_ws};

struct CountingAlloc;

static COUNTING: AtomicBool = AtomicBool::new(false);
static ALLOCS: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

const SERVER_PORT: u16 = 9101;
const ROUNDS: usize = 64;
const SMALL_TEXT: &str = "order:BTCUSDT:BUY:1.0000:65000.00:client-seq-00000000000000000001";
const LARGE_BIN: [u8; 512] = [0x5a; 512];

fn tcp_config() -> tcp::Config {
    tcp::Config { rx_capacity: 6 * 1460, tx_capacity: 8192, mss_cap: None }
}

fn open_stack(eal: &Eal, fixture: &RingPort, side: Side) -> Stack {
    let stack_config = StackConfig { max_sockets: 2, max_udp_sockets: 0, ..pair::config(side) };
    let mut config = fixture.config();
    let reserve = rx_reserve(config.rx_descriptors, config.rx_burst, stack_config.rx_staging, config.rx_pool.cache_size);
    config.rx_pool.count = u32::try_from(reserve + 64).unwrap();
    let frame_share = tcp::tx_mbuf_budget(&tcp_config(), config.mtu.into()) + 64;
    config.frame_pool.count =
        u32::try_from(frame_reserve(config.tx_descriptors, stack_config.tx_pending) + frame_share).unwrap();
    match Stack::new(fixture.open_with(eal, config), stack_config, T0) {
        Ok(stack) => stack,
        Err((_, error)) => panic!("{error}"),
    }
}

#[switch_runtime::task]
async fn ws_server(handle: NetHandle, mut listener: TcpListener) {
    let Ok(stream) = listener.accept().await else { return };
    drop(listener);
    let Ok(mut ws) = accept_ws(&handle, stream, Limits::default()).await else {
        return;
    };
    while let Ok(Some((message, mut sender))) = ws.recv_with_sender().await {
        if sender.send(message.kind(), message.bytes()).await.is_err() {
            return;
        }
    }
}

#[switch_runtime::task]
async fn ws_client(
    handle: NetHandle,
    remote: IpEndpoint,
    warmed: Rc<Cell<bool>>,
    go: Rc<Cell<bool>>,
    done: Rc<Cell<bool>>,
) {
    let local = IpListenEndpoint { addr: None, port: 0 };
    let stream = handle.tcp_connect(tcp_config(), remote, local).await.expect("tcp connect");
    let mut ws = connect_ws(&handle, stream, "zero-alloc.test", remote.port, "/", Limits::default())
        .await
        .expect("ws connect");

    // Warm up both paths before enabling allocation counting.
    ws.send_text(SMALL_TEXT).await.expect("warmup text");
    let m = ws.recv().await.expect("warmup recv").expect("warmup message");
    assert_eq!(m.text(), Some(SMALL_TEXT));

    ws.send_binary(&LARGE_BIN).await.expect("warmup bin");
    let m = ws.recv().await.expect("warmup bin recv").expect("warmup bin msg");
    assert_eq!(m.bytes(), &LARGE_BIN[..]);

    warmed.set(true);
    while !go.get() {
        yield_now().await;
    }

    for i in 0..ROUNDS {
        // Exercise non-blocking control servicing between sends.
        assert!(matches!(ws.poll_control(), Ok(Poll::Pending)));
        if i % 2 == 0 {
            ws.send_text(SMALL_TEXT).await.expect("send text");
            let msg = ws.recv().await.expect("recv text").expect("text echo");
            assert_eq!(msg.text(), Some(SMALL_TEXT));
        } else {
            ws.send_binary(&LARGE_BIN).await.expect("send bin");
            let msg = ws.recv().await.expect("recv bin").expect("bin echo");
            assert_eq!(msg.bytes(), &LARGE_BIN[..]);
        }
        assert!(matches!(ws.try_recv(), Ok(Poll::Pending)));
    }

    done.set(true);
}

#[switch_test_support::pinned_test]
fn steady_state_ws_frames_and_runtime_turns_make_zero_heap_allocations() {
    with_eal(|eal| {
        let fixtures = ["zaa", "zab"].map(|name| RingPort::new(name, 16, 16));
        let [a, b] = &fixtures;
        let mut server_net = Net::new(open_stack(eal, a, Side::A), NetConfig { ingress_budget: BUDGET });
        let mut client_net = Net::new(open_stack(eal, b, Side::B), NetConfig { ingress_budget: BUDGET });
        let (mut to_client, mut to_server) = (a.link_to(b), b.link_to(a));
        let mut rt = Runtime::new(0);

        let listener = server_net
            .handle()
            .tcp_listen(tcp_config(), IpListenEndpoint { addr: None, port: SERVER_PORT }, 1)
            .expect("listen");
        let warmed = Rc::new(Cell::new(false));
        let go = Rc::new(Cell::new(false));
        let done = Rc::new(Cell::new(false));

        let spawner = rt.spawner();
        spawner.spawn(ws_server(server_net.handle(), listener)).expect("spawn server");
        spawner
            .spawn(ws_client(
                client_net.handle(),
                IpEndpoint::new(Side::A.ip().into(), SERVER_PORT),
                warmed.clone(),
                go.clone(),
                done.clone(),
            ))
            .expect("spawn client");

        let mut step = |server_net: &mut Net, client_net: &mut Net, rt: &mut Runtime| {
            server_net.receive(T0).unwrap();
            client_net.receive(T0).unwrap();
            rt.poll(0).unwrap();
            server_net.send().unwrap();
            client_net.send().unwrap();
            to_client.forward();
            assert_lossless(&to_client, "server->client");
            to_server.forward();
            assert_lossless(&to_server, "client->server");
        };

        for _ in 0..2000 {
            if warmed.get() {
                break;
            }
            step(&mut server_net, &mut client_net, &mut rt);
        }
        assert!(warmed.get(), "warmup did not complete");

        // Measure steady-state masked/unmasked WebSocket frames + switch-runtime turns.
        go.set(true);
        ALLOCS.store(0, Ordering::SeqCst);
        COUNTING.store(true, Ordering::SeqCst);

        for _ in 0..10_000 {
            if done.get() {
                break;
            }
            step(&mut server_net, &mut client_net, &mut rt);
        }

        COUNTING.store(false, Ordering::SeqCst);
        let allocs = ALLOCS.load(Ordering::SeqCst);
        assert!(done.get(), "steady-state loop did not complete");
        assert_eq!(
            allocs, 0,
            "expected 0 heap allocations during steady-state switch-ws + switch-runtime turns, observed {allocs}"
        );

        rt.shutdown();
        let server_stack = server_net.into_stack().ok().expect("server handle leaked");
        let client_stack = client_net.into_stack().ok().expect("client handle leaked");
        to_client.free_held();
        to_server.free_held();
        for (fixture, port) in fixtures.iter().zip([server_stack.into_port(), client_stack.into_port()]) {
            fixture.drain();
            assert_eq!(fixture.in_use(), (0, 0));
            port.try_close().unwrap();
        }
        for fixture in fixtures {
            fixture.close();
        }
    });
}
