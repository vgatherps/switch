//! Proves zero heap allocations on the steady-state TLS 1.3 RX + TX hot path.
//!
//! Uses a `#[global_allocator]` counting wrapper around `System` and stack-backed frames so any
//! allocation inside `switch-tls` or vendored `rustls` during steady-state `seal` or `chunk`
//! fails the test immediately.

// ring's assembly cannot run under Miri, and switch-tls itself has no unsafe code.
#![cfg(not(miri))]

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::RefCell;
use std::io::{Read, Write};
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

use rustls::client::UnbufferedClientConnection;
use rustls::crypto::ring::default_provider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::unbuffered::{ConnectionState, UnbufferedStatus};
use rustls::version::TLS13;
use rustls::{ClientConfig, RootCertStore, ServerConfig, ServerConnection};
use switch_tls::{FrameTx, RxFrame, TlsRx, TlsTx, TxFrame};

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

const HOST: &str = "zero-alloc.test";
const FRAME_ROOM: usize = 1460;
const COUNT: usize = 64;

#[derive(Debug)]
struct StackTxFrame {
    buf: [u8; FRAME_ROOM],
    len: usize,
}

impl TxFrame for StackTxFrame {
    fn room_mut(&mut self) -> &mut [u8] {
        &mut self.buf
    }
}

struct StackRxFrame {
    buf: [u8; FRAME_ROOM],
    pos: usize,
    len: usize,
    stamp: u64,
}

impl RxFrame for StackRxFrame {
    fn payload(&self) -> &[u8] {
        &self.buf[self.pos..self.len]
    }

    fn payload_mut(&mut self) -> &mut [u8] {
        &mut self.buf[self.pos..self.len]
    }

    fn rx_timestamp(&self) -> u64 {
        self.stamp
    }

    fn advance(&mut self, cnt: usize) {
        assert!(self.pos + cnt <= self.len);
        self.pos += cnt;
    }
}

struct StackTx {
    sent: Rc<RefCell<Vec<u8>>>,
}

impl FrameTx for StackTx {
    type Frame = StackTxFrame;
    type Sealed = StackTxFrame;
    type Error = ();

    async fn alloc(&mut self) -> Result<StackTxFrame, ()> {
        Ok(StackTxFrame {
            buf: [0; FRAME_ROOM],
            len: 0,
        })
    }

    async fn room(&mut self, _len: usize) -> Result<(), ()> {
        Ok(())
    }

    fn plain(&self) -> (usize, usize) {
        (0, FRAME_ROOM)
    }

    fn seal(&mut self, mut f: StackTxFrame, len: usize) -> Result<StackTxFrame, ()> {
        f.len = len;
        Ok(f)
    }

    fn try_send(&mut self, f: StackTxFrame) -> Result<(), StackTxFrame> {
        self.sent.borrow_mut().extend_from_slice(&f.buf[..f.len]);
        Ok(())
    }

    fn shutdown(&mut self) {}

    async fn delivered(&mut self) {}
}

fn ready<F: std::future::Future>(f: F) -> F::Output {
    let mut cx = Context::from_waker(Waker::noop());
    match pin!(f).poll(&mut cx) {
        Poll::Ready(v) => v,
        Poll::Pending => panic!("unexpected Pending"),
    }
}

struct Handshake {
    tx: TlsTx<StackTx>,
    rx: TlsRx<StackRxFrame, StackTx>,
    server: ServerConnection,
    sent: Rc<RefCell<Vec<u8>>>,
}

fn handshake() -> Handshake {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec![HOST.to_owned()]).unwrap();
    let cert: CertificateDer<'static> = cert.der().clone();
    let key = PrivatePkcs8KeyDer::from(signing_key.serialize_der());

    let provider = Arc::new(default_provider());
    let server_config = Arc::new(
        ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert.clone()], PrivateKeyDer::Pkcs8(key))
            .unwrap(),
    );
    let mut roots = RootCertStore::empty();
    roots.add(cert).unwrap();
    let client_config = Arc::new(
        ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&TLS13])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    );

    let mut client =
        UnbufferedClientConnection::new(client_config, ServerName::try_from(HOST).unwrap()).unwrap();
    let mut server = ServerConnection::new(server_config).unwrap();
    let mut to_client = Vec::new();
    loop {
        let UnbufferedStatus { discard, state } = client.process_tls_records(&mut to_client);
        let done = match state.unwrap() {
            ConnectionState::EncodeTlsData(mut data) => {
                let mut buf = [0u8; 1 << 15];
                let len = data.encode(&mut buf).unwrap();
                let mut tls = &buf[..len];
                while !tls.is_empty() {
                    server.read_tls(&mut tls).unwrap();
                }
                false
            }
            ConnectionState::TransmitTlsData(data) => {
                data.done();
                server.process_new_packets().unwrap();
                false
            }
            ConnectionState::BlockedHandshake => {
                while server.wants_write() {
                    server.write_tls(&mut to_client).unwrap();
                }
                false
            }
            ConnectionState::WriteTraffic(_) => true,
            other => panic!("unexpected handshake state {other:?}"),
        };
        to_client.drain(..discard);
        if done {
            break;
        }
    }

    // Pre-reserve wire buffer so steady-state try_send never reallocates.
    let sent = Rc::new(RefCell::new(Vec::with_capacity(256 * 1024)));
    let mut tx = TlsTx::new(client, StackTx { sent: sent.clone() }, None);
    let mut rx = TlsRx::<StackRxFrame, StackTx>::new();

    // Drain initial server post-handshake records (NewSessionTicket) before measuring.
    let mut tickets = Vec::new();
    while server.wants_write() {
        server.write_tls(&mut tickets).unwrap();
    }
    for piece in tickets.chunks(FRAME_ROOM) {
        let mut frame = StackRxFrame {
            buf: [0; FRAME_ROOM],
            pos: 0,
            len: piece.len(),
            stamp: 0,
        };
        frame.buf[..piece.len()].copy_from_slice(piece);
        rx.push(frame);
        assert!(rx.chunk(&mut tx).unwrap().is_none());
    }

    Handshake { tx, rx, server, sent }
}

#[test]
fn steady_state_rx_and_tx_make_zero_heap_allocations() {
    let Handshake { mut tx, mut rx, mut server, sent } = handshake();
    let (head, room) = tx.plain();
    assert!(room >= 1024);

    // Prepare COUNT distinct server -> client encrypted records, each fitting in one frame.
    let mut rx_frames = Vec::with_capacity(COUNT);
    let mut expected_rx = Vec::with_capacity(COUNT);
    for i in 0..COUNT {
        let len = 1 + ((i * 17) % 1024);
        let plain: Vec<u8> = (0..len).map(|j| ((i * 31 + j * 13) & 0xff) as u8).collect();
        server.writer().write_all(&plain).unwrap();
        let mut record = Vec::new();
        while server.wants_write() {
            server.write_tls(&mut record).unwrap();
        }
        assert!(record.len() <= FRAME_ROOM);
        let mut frame = StackRxFrame {
            buf: [0; FRAME_ROOM],
            pos: 0,
            len: record.len(),
            stamp: i as u64 + 1,
        };
        frame.buf[..record.len()].copy_from_slice(&record);
        rx_frames.push(frame);
        expected_rx.push(plain);
    }

    // Prepare COUNT distinct client -> server plaintexts.
    let tx_plains: Vec<Vec<u8>> = (0..COUNT)
        .map(|i| {
            let len = 1 + ((i * 23) % 1024);
            (0..len).map(|j| ((i * 19 + j * 7) & 0xff) as u8).collect()
        })
        .collect();

    // Hot-path measurement: 0 heap allocations across all TX seals and RX decrypts.
    ALLOCS.store(0, Ordering::SeqCst);
    COUNTING.store(true, Ordering::SeqCst);

    for plain in &tx_plains {
        let mut f = ready(tx.alloc()).unwrap();
        f.room_mut()[head..head + plain.len()].copy_from_slice(plain);
        let sealed = tx.seal(f, plain.len()).unwrap();
        tx.try_send(sealed).unwrap();
    }

    for (frame, expected) in rx_frames.into_iter().zip(&expected_rx) {
        let stamp = frame.stamp;
        rx.push(frame);
        let chunk = rx.chunk(&mut tx).unwrap().expect("expected plaintext record");
        assert_eq!(chunk.rx_timestamp, stamp);
        assert_eq!(chunk.bytes, expected.as_slice());
        let len = chunk.bytes.len();
        rx.consume(len);
        assert!(rx.chunk(&mut tx).unwrap().is_none());
    }

    COUNTING.store(false, Ordering::SeqCst);
    let allocs = ALLOCS.load(Ordering::SeqCst);
    assert_eq!(
        allocs, 0,
        "expected 0 heap allocations during steady-state TLS 1.3 RX+TX, observed {allocs}"
    );

    // Verify the server decrypts every record the client encrypted in place.
    let wire = sent.borrow();
    let mut tls = &wire[..];
    let mut server_got = Vec::new();
    while !tls.is_empty() {
        server.read_tls(&mut tls).unwrap();
        server.process_new_packets().unwrap();
        let mut tmp = [0u8; 4096];
        loop {
            match server.reader().read(&mut tmp) {
                Ok(0) => break,
                Ok(n) => server_got.extend_from_slice(&tmp[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("server read failed: {e}"),
            }
        }
    }
    let expected_tx: Vec<u8> = tx_plains.into_iter().flatten().collect();
    assert_eq!(server_got, expected_tx);
}
