//! One echo on the Net against a raw network stack peer, criterion group "echo":
//! - `tcp/64`: echoes 64 B of TCP payload as `switch-bench/src/serve.rs`'s tcp echo does;
//! - `ws/64`: echoes one 64 B binary message through switch-ws (`accept_ws`, `recv_with_sender`);
//! - `wss/64` and `wss/512`: echoes 64 B and 512 B binary messages over TLS 1.3 (`switch_ws::net::connect`,
//!   `recv_with_sender`) against an in-process `rustls::ServerConnection` peer.
//!
//! Timed per echo: the Net's receive that takes the peer's segment in and wakes the echo task, the
//! task's poll (receive, send) and the Net's send that transmits the echo. Untimed: the peer's
//! send, its turn and the links. The clock stays at `T0`: each request carries the ACK of the
//! previous echo, so no timer runs.

use std::hint::black_box;
use std::io::{Read, Write};
use std::sync::Arc;
use std::time::{Duration as Wall, Instant as Clock};

use criterion::{Criterion, criterion_group, criterion_main};
use dpdk_smoltcp::{Eal, Stack, StackConfig, TcpHandle, frame_reserve, rx_reserve};
use rustls::crypto::ring::default_provider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::version::TLS13;
use rustls::{ClientConfig, RootCertStore, ServerConfig, ServerConnection};
use switch_net::{Error, IpEndpoint, IpListenEndpoint, Net, NetConfig, NetHandle, TcpListener, tcp};
use switch_runtime::{Runtime, Spawner};
use switch_test_kit::pair::{self, BUDGET, Side, T0, assert_lossless};
use switch_test_kit::ring_port::RingPort;
use switch_test_kit::wire::Link;
use switch_test_kit::with_eal;
use switch_ws::Limits;
use switch_ws::net::{accept_ws, connect};

const PAYLOAD: usize = 64;
const SERVER_PORT: u16 = 9001;
const CLIENT_PORT: u16 = 49152;
const WSS_HOST: &str = "bench.test";
/// A key from RFC 6455 §1.3; the peer does not check the accept value.
const UPGRADE: &[u8] = b"GET / HTTP/1.1\r\nHost: bench\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";

fn tcp_config() -> tcp::Config {
    tcp::Config { rx_capacity: 6 * 1460, tx_capacity: 4096, mss_cap: None }
}

/// A Stack with one TCP slot.
fn open(eal: &Eal, fixture: &RingPort, side: Side) -> Stack {
    let stack_config = StackConfig { max_sockets: 1, max_udp_sockets: 1, ..pair::config(side) };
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

/// The echo on the Net (side A), its peer a raw Stack (side B), over two lossless links.
struct Bench {
    rt: Runtime,
    to_peer: Link,
    to_net: Link,
    net: Net,
    peer: Stack,
    peer_sock: TcpHandle,
    fixtures: [RingPort; 2],
}

impl Bench {
    /// Side B connects to the echo task `spawn` starts on Side A's accepted stream.
    fn new(eal: &Eal, name: &str, spawn: impl FnOnce(&Spawner, NetHandle, TcpListener) -> bool) -> Self {
        let fixtures = ["a", "b"].map(|side| RingPort::new(&format!("{name}{side}"), 16, 16));
        let [a, b] = &fixtures;
        let net = Net::new(open(eal, a, Side::A), NetConfig { ingress_budget: BUDGET });
        let mut peer = open(eal, b, Side::B);
        let (to_peer, to_net) = (a.link_to(b), b.link_to(a));
        let rt = Runtime::new(0);
        let handle = net.handle();
        let local = IpListenEndpoint { addr: None, port: SERVER_PORT };
        let listener = handle.tcp_listen(tcp_config(), local, 1).expect("listen");
        assert!(spawn(&rt.spawner(), handle, listener), "spawn");
        let peer_sock = peer.add_tcp(tcp_config()).unwrap();
        let remote = IpEndpoint::new(Side::A.ip().into(), SERVER_PORT);
        peer.connect(&peer_sock, remote, IpListenEndpoint { addr: None, port: CLIENT_PORT }).unwrap();
        let mut bench = Self { rt, to_peer, to_net, net, peer, peer_sock, fixtures };
        bench.until(|b| b.peer.tcp(&b.peer_sock).state() == tcp::State::Established);
        bench
    }

    /// Side A (`Net`) connects outbound to Side B (`peer`), which listens on `SERVER_PORT`.
    fn new_outbound(eal: &Eal, name: &str, spawn: impl FnOnce(&Spawner, NetHandle, IpEndpoint) -> bool) -> Self {
        let fixtures = ["a", "b"].map(|side| RingPort::new(&format!("{name}{side}"), 16, 16));
        let [a, b] = &fixtures;
        let net = Net::new(open(eal, a, Side::A), NetConfig { ingress_budget: BUDGET });
        let mut peer = open(eal, b, Side::B);
        let (to_peer, to_net) = (a.link_to(b), b.link_to(a));
        let rt = Runtime::new(0);
        let peer_sock = peer.add_tcp(tcp_config()).unwrap();
        peer.listen(&peer_sock, SERVER_PORT).unwrap();
        let remote = IpEndpoint::new(Side::B.ip().into(), SERVER_PORT);
        assert!(spawn(&rt.spawner(), net.handle(), remote), "spawn");
        let mut bench = Self { rt, to_peer, to_net, net, peer, peer_sock, fixtures };
        bench.until(|b| b.peer.tcp(&b.peer_sock).state() == tcp::State::Established);
        bench
    }

    /// Net receive, task poll, Net send, Net→peer, peer turn, peer→Net.
    fn round(&mut self) {
        self.net_side();
        self.to_peer.forward();
        assert_lossless(&self.to_peer, "Net→peer");
        self.peer.turn(T0, BUDGET).unwrap();
        self.to_net.forward();
        assert_lossless(&self.to_net, "peer→Net");
    }

    /// What one echo costs the Net: the timed part, and the function to collect under callgrind
    /// (`--toggle-collect='*net_side*'`).
    #[inline(never)]
    fn net_side(&mut self) {
        self.net.receive(T0).unwrap();
        self.rt.poll(0).unwrap();
        self.net.send().unwrap();
    }

    fn until(&mut self, mut done: impl FnMut(&mut Self) -> bool) {
        for _ in 0..1000 {
            if done(self) {
                return;
            }
            self.round();
        }
        panic!("condition not reached");
    }

    /// Queues `bytes` at the peer and hands them to the Net's RX ring.
    fn request(&mut self, bytes: &[u8]) {
        assert_eq!(self.peer.tcp_mut(&self.peer_sock).send_slice(bytes), Ok(bytes.len()));
        self.peer.turn(T0, BUDGET).unwrap();
        assert_eq!(self.to_net.forward(), 1, "one segment toward the Net");
    }

    /// Takes the Net's frames in at the peer; the bytes it has read.
    fn response(&mut self) -> Vec<u8> {
        self.to_peer.forward();
        assert_lossless(&self.to_peer, "Net→peer");
        self.peer.turn(T0, BUDGET).unwrap();
        pair::drain_bytes(self.peer.tcp_mut(&self.peer_sock)).unwrap_or_default()
    }

    /// Timed: what one echo of `request` costs the Net; the peer must read `echo` back.
    fn echo(&mut self, request: &[u8], echo: &[u8]) -> Wall {
        self.request(request);
        let start = Clock::now();
        self.net_side();
        let timed = start.elapsed();
        assert_eq!(self.response(), echo, "the echo came back whole in one round");
        timed
    }

    /// Every task and socket dropped, then both Stacks and Ports closed.
    fn close(self) {
        let Self { mut rt, mut to_peer, mut to_net, net, peer, peer_sock, fixtures } = self;
        rt.shutdown();
        drop(peer_sock);
        let net = net.into_stack().ok().expect("a socket is still alive");
        to_peer.free_held();
        to_net.free_held();
        for (fixture, port) in fixtures.iter().zip([net.into_port(), peer.into_port()]) {
            fixture.drain();
            assert_eq!(fixture.in_use(), (0, 0));
            port.try_close().unwrap();
        }
        for fixture in fixtures {
            fixture.close();
        }
    }
}

fn tls_configs() -> (Arc<ServerConfig>, Arc<ClientConfig>) {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec![WSS_HOST.to_owned()]).unwrap();
    let cert: CertificateDer<'static> = cert.der().clone();
    let key = PrivatePkcs8KeyDer::from(signing_key.serialize_der());
    let provider = Arc::new(default_provider());
    let server = Arc::new(
        ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert.clone()], PrivateKeyDer::Pkcs8(key))
            .unwrap(),
    );
    let mut roots = RootCertStore::empty();
    roots.add(cert).unwrap();
    let client = Arc::new(
        ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&TLS13])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    );
    (server, client)
}

/// Builds an unmasked server->client binary WebSocket frame for `payload`.
fn server_ws_binary(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + payload.len());
    out.push(0x82);
    if payload.len() <= 125 {
        out.push(payload.len() as u8);
    } else {
        out.push(126);
        out.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    }
    out.extend_from_slice(payload);
    out
}

/// Decodes one masked client->server binary WebSocket frame and verifies its payload equals `want`.
fn assert_client_ws_binary(frame: &[u8], want: &[u8]) {
    assert_eq!(frame[0], 0x82, "expected FIN|Binary");
    assert_ne!(frame[1] & 0x80, 0, "client frame must be masked");
    let (len, hdr) = match frame[1] & 0x7f {
        126 => (u16::from_be_bytes([frame[2], frame[3]]) as usize, 8),
        n => (n as usize, 6),
    };
    assert_eq!(len, want.len(), "payload length mismatch");
    assert_eq!(frame.len(), hdr + len, "unexpected trailing bytes");
    let mask = &frame[hdr - 4..hdr];
    for (i, (&b, &w)) in frame[hdr..].iter().zip(want).enumerate() {
        assert_eq!(b ^ mask[i & 3], w, "payload mismatch at byte {i}");
    }
}

/// Drives one TLS 1.3 + WebSocket client echo benchmark on Side A against `rustls::ServerConnection`.
struct WssBench {
    bench: Bench,
    server: ServerConnection,
}

impl WssBench {
    fn new(eal: &Eal, name: &str) -> Self {
        let (server_cfg, client_cfg) = tls_configs();
        let bench = Bench::new_outbound(eal, name, |s, h, remote| {
            s.spawn(wss_echo(h, client_cfg, remote)).is_ok()
        });
        let server = ServerConnection::new(server_cfg).unwrap();
        let mut wss = Self { bench, server };

        // Complete TLS 1.3 handshake + HTTP WebSocket upgrade.
        let mut upgrade_req = Vec::new();
        for _ in 0..2000 {
            wss.bench.round();
            wss.pump_server_rx(&mut upgrade_req);
            wss.pump_server_tx();
            if upgrade_req.ends_with(b"\r\n\r\n") {
                break;
            }
        }
        assert!(upgrade_req.ends_with(b"\r\n\r\n"), "did not receive WS upgrade request");
        let req_str = std::str::from_utf8(&upgrade_req).unwrap();
        let key = req_str
            .lines()
            .find_map(|line| {
                let (k, v) = line.split_once(':')?;
                k.eq_ignore_ascii_case("Sec-WebSocket-Key").then(|| v.trim())
            })
            .expect("Sec-WebSocket-Key header");
        let accept = tungstenite::handshake::derive_accept_key(key.as_bytes());
        let resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Accept: {accept}\r\n\r\n"
        );
        wss.server.writer().write_all(resp.as_bytes()).unwrap();
        wss.pump_server_tx();
        // Deliver 101 response + any NewSessionTicket records and warm up one echo.
        for _ in 0..8 {
            wss.bench.round();
        }
        let warm = [0xaa; 16];
        let warm_frame = server_ws_binary(&warm);
        wss.echo(&warm_frame, &warm);
        wss
    }

    fn pump_server_rx(&mut self, plain_out: &mut Vec<u8>) {
        let rx = pair::drain_bytes(self.bench.peer.tcp_mut(&self.bench.peer_sock)).unwrap_or_default();
        if rx.is_empty() {
            return;
        }
        let mut slice = rx.as_slice();
        while !slice.is_empty() {
            self.server.read_tls(&mut slice).unwrap();
            self.server.process_new_packets().unwrap();
            let mut tmp = [0u8; 4096];
            loop {
                match self.server.reader().read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => plain_out.extend_from_slice(&tmp[..n]),
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(e) => panic!("server read: {e}"),
                }
            }
        }
    }

    fn pump_server_tx(&mut self) {
        let mut out = Vec::new();
        while self.server.wants_write() {
            self.server.write_tls(&mut out).unwrap();
        }
        if !out.is_empty() {
            let mut sent = 0;
            while sent < out.len() {
                let n = self.bench.peer.tcp_mut(&self.bench.peer_sock).send_slice(&out[sent..]).unwrap();
                sent += n;
                self.bench.peer.turn(T0, BUDGET).unwrap();
                self.bench.to_net.forward();
                if sent < out.len() {
                    self.bench.round();
                }
            }
        }
    }

    /// Timed: one WSS binary echo of `ws_frame` (carrying `payload`).
    fn echo(&mut self, ws_frame: &[u8], payload: &[u8]) -> Wall {
        self.server.writer().write_all(ws_frame).unwrap();
        let mut record = Vec::new();
        while self.server.wants_write() {
            self.server.write_tls(&mut record).unwrap();
        }
        self.bench.request(&record);

        let start = Clock::now();
        self.bench.net_side();
        let timed = start.elapsed();

        let resp_tls = self.bench.response();
        let mut slice = resp_tls.as_slice();
        let mut plain = Vec::new();
        while !slice.is_empty() {
            self.server.read_tls(&mut slice).unwrap();
            self.server.process_new_packets().unwrap();
            let mut tmp = [0u8; 2048];
            loop {
                match self.server.reader().read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => plain.extend_from_slice(&tmp[..n]),
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(e) => panic!("server read: {e}"),
                }
            }
        }
        assert_client_ws_binary(&plain, payload);
        timed
    }

    fn close(self) {
        self.bench.close();
    }
}

/// serve.rs's tcp echo: each received segment back, frame by frame.
#[switch_runtime::task]
async fn tcp_echo(handle: NetHandle, mut listener: TcpListener) {
    let Ok(stream) = listener.accept().await else { return };
    drop(listener);
    let (mut rx, mut tx) = stream.split();
    loop {
        let Ok(received) = rx.recv().await else {
            return;
        };
        let mut rest = received.payload();
        while !rest.is_empty() {
            let mut frame = handle.tx_frame().await;
            let len = rest.len().min(frame.len());
            frame.as_mut()[..len].copy_from_slice(&rest[..len]);
            frame.truncate(len);
            let mut frame = frame.freeze();
            rest = &rest[len..];
            loop {
                match tx.try_send(frame) {
                    Ok(()) => break,
                    Err((back, Error::Full)) => {
                        frame = back;
                        if tx.room(len).await.is_err() {
                            return;
                        }
                    }
                    Err(_) => return,
                }
            }
        }
    }
}

/// serve.rs's ws echo: each message back with its kind, through switch-ws.
#[switch_runtime::task]
async fn ws_echo(handle: NetHandle, mut listener: TcpListener) {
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

/// wss:// client echo: connects over TLS 1.3 and echoes each received message back.
#[switch_runtime::task]
async fn wss_echo(handle: NetHandle, config: Arc<ClientConfig>, remote: IpEndpoint) {
    let local = IpListenEndpoint { addr: None, port: CLIENT_PORT };
    let Ok(stream) = handle.tcp_connect(tcp_config(), remote, local).await else { return };
    let Ok(mut wss) = connect(&handle, stream, config, WSS_HOST, remote.port, "/", Limits::default()).await else {
        return;
    };
    while let Ok(Some((message, mut sender))) = wss.recv_with_sender().await {
        if sender.send(message.kind(), message.bytes()).await.is_err() {
            return;
        }
    }
}

fn run(c: &mut Criterion, bench: &mut Bench, name: &str, request: &[u8], echo: &[u8]) {
    let mut group = c.benchmark_group("echo");
    group.bench_function(name, |b| {
        b.iter_custom(|iters| (0..iters).map(|_| black_box(bench.echo(request, echo))).sum())
    });
    group.finish();
}

fn run_wss(c: &mut Criterion, bench: &mut WssBench, name: &str, payload: &[u8]) {
    let request = server_ws_binary(payload);
    let mut group = c.benchmark_group("echo");
    group.bench_function(name, |b| {
        b.iter_custom(|iters| (0..iters).map(|_| black_box(bench.echo(&request, payload))).sum())
    });
    group.finish();
}

fn echo(c: &mut Criterion) {
    with_eal(|eal| {
        let payload = [0x5a; PAYLOAD];

        let mut bench = Bench::new(eal, "et", |s, h, a| s.spawn(tcp_echo(h, a)).is_ok());
        run(c, &mut bench, &format!("tcp/{PAYLOAD}"), &payload, &payload);
        bench.close();

        let mut bench = Bench::new(eal, "ew", |s, h, a| s.spawn(ws_echo(h, a)).is_ok());
        bench.request(UPGRADE);
        let mut head = Vec::new();
        bench.until(|b| {
            head.extend(b.response());
            head.ends_with(b"\r\n\r\n")
        });
        assert!(head.starts_with(b"HTTP/1.1 101"), "{}", String::from_utf8_lossy(&head));
        // Client frames are masked; a zero mask leaves the payload as it is.
        let request = [&[0x82, 0x80 | PAYLOAD as u8, 0, 0, 0, 0][..], &payload].concat();
        let echo = [&[0x82, PAYLOAD as u8][..], &payload].concat();
        run(c, &mut bench, &format!("ws/{PAYLOAD}"), &request, &echo);
        bench.close();

        let mut bench = WssBench::new(eal, "es64");
        run_wss(c, &mut bench, "wss/64", &[0x5a; 64]);
        bench.close();

        let mut bench = WssBench::new(eal, "es512");
        run_wss(c, &mut bench, "wss/512", &[0x5a; 512]);
        bench.close();
    })
}

criterion_group!(benches, echo);
criterion_main!(benches);
