//! TlsRx over an in-process rustls server: records in the stream are cut into frames in every
//! way that matters, and each record must come out once, in order, with the stamp of the frame
//! holding its first byte, decrypted inside that frame unless it straddles frames.

// ring's assembly cannot run under Miri, and switch-tls itself has no unsafe code.
#![cfg(not(miri))]

mod common;

use std::ops::Range;

use common::*;
use rustls::crypto::cipher::{MessageEncrypter, OutboundChunks, OutboundPlainMessage};
use rustls::{
    AlertDescription, ConnectionTrafficSecrets, ContentType, ProtocolVersion, SupportedCipherSuite,
};
use switch_tls::{Error, FrameTx, TlsRx, TlsTx};

/// Tickets, application data of several sizes, a key update, more data, close_notify.
fn standard(peer: &mut Peer) -> Stream {
    let mut stream = Stream::default();
    peer.flush(&mut stream);
    for (seed, len) in [1, 2, 31, 200].into_iter().enumerate() {
        peer.send(&mut stream, &message(seed, len));
    }
    peer.server.refresh_traffic_keys().unwrap();
    peer.send(&mut stream, &message(10, 17));
    peer.send(&mut stream, &message(11, 64));
    peer.close_notify(&mut stream);
    stream
}

/// Builds a stream with `build` on a fresh connection, cuts it at `cuts(stream)`, and checks
/// every record and the clean close.
fn check(
    max_fragment_size: Option<usize>,
    build: fn(&mut Peer) -> Stream,
    cuts: impl Fn(&Stream) -> Vec<usize>,
) {
    let mut peer = connect(max_fragment_size);
    let stream = build(&mut peer);
    let cuts = cuts(&stream);
    let mut received = receive(&mut peer.tx, split(&stream.bytes, &cuts));
    assert_eq!(received.error, None, "cuts {cuts:?}");
    assert_received(&received.got, &stream.records, &cuts);
    assert!(received.rx.eof(), "cuts {cuts:?}");
    assert_eq!(received.rx.fin(&mut peer.tx), Ok(()));
}

fn stream_len(max_fragment_size: Option<usize>, build: fn(&mut Peer) -> Stream) -> usize {
    build(&mut connect(max_fragment_size)).bytes.len()
}

#[test]
fn one_frame_holds_the_whole_stream() {
    check(None, standard, |_| vec![]);
}

#[test]
#[cfg_attr(miri, ignore)]
fn boundary_split_points_across_two_frames() {
    let len = stream_len(None, standard);
    for cut in [1, 3, 5, 6, 32, len / 3, len / 2, (2 * len) / 3, len - 5, len - 1] {
        if cut > 0 && cut < len {
            check(None, standard, |_| vec![cut]);
        }
    }
}

#[test]
fn every_byte_its_own_frame() {
    check(None, standard, |s| (1..s.bytes.len()).collect());
}

#[test]
#[cfg_attr(miri, ignore)]
fn random_partitions() {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = move |bound: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % bound as u64) as usize
    };
    let len = stream_len(None, standard);
    for _ in 0..10 {
        let mut cuts: Vec<usize> = (0..1 + next(12)).map(|_| 1 + next(len - 1)).collect();
        cuts.sort_unstable();
        cuts.dedup();
        check(None, standard, |_| cuts.clone());
    }
}

#[test]
fn many_records_per_frame() {
    for per_frame in [1, 2, 4, 8] {
        check(None, standard, |s| {
            records(&s.bytes)
                .iter()
                .skip(per_frame - 1)
                .step_by(per_frame)
                .map(|r| r.end)
                .filter(|&end| end < s.bytes.len())
                .collect()
        });
    }
}

fn fragmented(peer: &mut Peer) -> Stream {
    let mut stream = Stream::default();
    peer.flush(&mut stream);
    assert!(
        records(&stream.bytes).len() > 2,
        "tickets are split across records"
    );
    peer.send(&mut stream, &message(1, 100));
    peer.close_notify(&mut stream);
    stream
}

/// Small records split the server's session tickets across records, so rustls keeps the
/// first fragments undiscarded until the message completes, across frames.
#[test]
#[cfg_attr(miri, ignore)]
fn handshake_messages_fragmented_across_records() {
    let len = stream_len(Some(64), fragmented);
    for cut in [1, 3, 5, 64, len / 2, len - 5] {
        if cut < len {
            check(Some(64), fragmented, |_| vec![cut]);
        }
    }
    check(Some(64), fragmented, |s| (1..s.bytes.len()).collect());
}

fn max_size(peer: &mut Peer) -> Stream {
    let mut stream = Stream::default();
    peer.flush(&mut stream);
    peer.send(&mut stream, &message(1, 1 << 14));
    peer.send(&mut stream, &message(2, 1 << 14));
    peer.close_notify(&mut stream);
    stream
}

#[test]
fn max_size_records() {
    check(None, max_size, |_| vec![]);
    for at in [1, 5, 1000, (1 << 14) + 5, (1 << 14) + 21] {
        check(None, max_size, |s| vec![s.records[0].wire.start + at]);
    }
}

#[test]
fn bad_tag_is_rejected_without_releasing_plaintext() {
    for straddle in [false, true] {
        let mut peer = connect(None);
        let mut stream = standard(&mut peer);
        let bad = &stream.records[2];
        stream.bytes[bad.wire.end - 1] ^= 1;
        let cuts = if straddle {
            vec![bad.wire.start + 3]
        } else {
            vec![]
        };

        let mut received = receive(&mut peer.tx, split(&stream.bytes, &cuts));
        assert_received(&received.got, &stream.records[..2], &cuts);
        let error = Some(Error::Tls(rustls::Error::DecryptError));
        assert_eq!(received.error, error);
        assert_eq!(received.rx.chunk(&mut peer.tx).err(), error);
        assert_eq!(received.rx.fin(&mut peer.tx).err(), error);
    }
}

#[test]
fn fatal_alert_is_an_error() {
    let mut peer = connect(None);
    let mut stream = Stream::default();
    peer.send(&mut stream, b"hello");
    peer.fatal_alert(&mut stream);

    let received = receive(&mut peer.tx, vec![stream.bytes]);
    assert_eq!(received.got.len(), 1);
    assert_eq!(received.got[0].plaintext, b"hello");
    assert_eq!(
        received.error,
        Some(Error::Tls(rustls::Error::AlertReceived(
            AlertDescription::DecodeError
        )))
    );
}

#[test]
fn bytes_after_close_notify_are_ignored() {
    let mut peer = connect(None);
    let mut stream = Stream::default();
    peer.send(&mut stream, b"hello");
    peer.close_notify(&mut stream);
    let after = stream.bytes.len();
    stream
        .bytes
        .extend_from_slice(&[0x17, 0x03, 0x03, 0x00, 0x10]);

    let mut received = receive(&mut peer.tx, split(&stream.bytes, &[after + 2]));
    assert_eq!(received.error, None);
    assert_eq!(received.got.len(), 1);
    assert!(received.rx.eof());

    let ignored = VecFrame::new(b"ignored".to_vec(), 9);
    received.rx.push(ignored);
    assert!(received.rx.chunk(&mut peer.tx).unwrap().is_none());
    assert_eq!(received.rx.fin(&mut peer.tx), Ok(()));
}

#[test]
fn fin_without_close_notify_is_truncation() {
    for partial in [false, true] {
        let mut peer = connect(None);
        let mut stream = Stream::default();
        peer.send(&mut stream, b"hello");
        peer.send(&mut stream, b"world");
        let end = if partial {
            stream.records[1].wire.start + 3
        } else {
            stream.records[0].wire.end
        };

        let mut received = receive(&mut peer.tx, vec![stream.bytes[..end].to_vec()]);
        assert_eq!(received.error, None);
        assert_eq!(received.got.len(), 1);
        assert!(!received.rx.eof());
        assert_eq!(received.rx.fin(&mut peer.tx), Err(Error::Truncated));
        assert_eq!(
            received.rx.chunk(&mut peer.tx).err(),
            Some(Error::Truncated)
        );
    }
}

#[test]
#[should_panic]
fn push_before_chunk_drained_panics() {
    let mut peer = connect(None);
    let mut stream = Stream::default();
    peer.send(&mut stream, b"hello");
    let mut rx = TlsRx::<VecFrame, TestTx>::new();
    let first = VecFrame::new(stream.bytes, 0);
    rx.push(first);
    assert!(rx.chunk(&mut peer.tx).unwrap().is_some());
    let second = VecFrame::new(vec![], 1);
    rx.push(second);
}

/// Record length errors, inside a frame, split across frames at every header offset, with and
/// without the body: a header over rustls's 18431 B bound fails as soon as the header is
/// complete; a record over the TLS 1.3 bound of 2^14 + 256 B fails once whole (rustls checks
/// the ciphertext, then sends record_overflow); one at the bound, of zeros, fails
/// authentication once whole.
#[test]
fn record_length_errors() {
    let too_large = rustls::Error::InvalidMessage(rustls::InvalidMessage::MessageTooLarge);
    for (len, error, at_header) in [
        (16640, rustls::Error::DecryptError, false),
        (16641, rustls::Error::PeerSentOversizedRecord, false),
        (0xffff, too_large, true),
    ] {
        for with_body in [true, false] {
            for header_cut in [0, 3] {
                let mut peer = connect(None);
                let mut stream = Stream::default();
                peer.send(&mut stream, b"hello");
                let at = stream.bytes.len();
                let [hi, lo] = u16::try_from(len).unwrap().to_be_bytes();
                stream.bytes.extend_from_slice(&[0x17, 0x03, 0x03, hi, lo]);
                if with_body {
                    stream.bytes.resize(at + 5 + len, 0);
                }
                let cuts = if header_cut == 0 {
                    vec![]
                } else {
                    vec![at + header_cut]
                };

                let received = receive(&mut peer.tx, split(&stream.bytes, &cuts));
                assert_received(&received.got, &stream.records, &cuts);
                let expected = (at_header || with_body).then(|| Error::Tls(error.clone()));
                assert_eq!(received.error, expected, "len {len} cuts {cuts:?}");
            }
        }
    }
}

/// Seals records with the server's traffic keys, for streams the rustls server API does not
/// produce.
struct Sealer {
    encrypter: Box<dyn MessageEncrypter>,
    seq: u64,
}

impl Sealer {
    /// Takes over the server's sending side once its queued records are in `stream`.
    fn new(mut peer: Peer, stream: &mut Stream) -> (TlsTx<TestTx>, Self) {
        peer.flush(stream);
        let Some(SupportedCipherSuite::Tls13(suite)) = peer.server.negotiated_cipher_suite() else {
            panic!("TLS 1.3 suite negotiated");
        };
        let (seq, secrets) = peer.server.dangerous_extract_secrets().unwrap().tx;
        let (key, iv) = match secrets {
            ConnectionTrafficSecrets::Aes128Gcm { key, iv }
            | ConnectionTrafficSecrets::Aes256Gcm { key, iv }
            | ConnectionTrafficSecrets::Chacha20Poly1305 { key, iv } => (key, iv),
            _ => unreachable!("TLS 1.3 suites"),
        };
        let encrypter = suite.aead_alg.encrypter(key, iv);
        (peer.tx, Self { encrypter, seq })
    }

    fn seal(&mut self, typ: ContentType, payload: &[u8], stream: &mut Stream) -> Range<usize> {
        let msg = OutboundPlainMessage {
            typ,
            version: ProtocolVersion::TLSv1_2,
            payload: OutboundChunks::Single(payload),
        };
        let at = stream.bytes.len();
        stream
            .bytes
            .extend(self.encrypter.encrypt(msg, self.seq).unwrap().encode());
        self.seq += 1;
        at..stream.bytes.len()
    }
}

/// A NewSessionTicket message carrying a `len`-byte ticket.
fn ticket(len: usize) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend(3600u32.to_be_bytes()); // lifetime
    body.extend(0u32.to_be_bytes()); // age_add
    body.push(0); // empty nonce
    body.extend(u16::try_from(len).unwrap().to_be_bytes());
    body.resize(body.len() + len, 7);
    body.extend(0u16.to_be_bytes()); // no extensions
    let mut msg = vec![4];
    msg.extend(&u32::try_from(body.len()).unwrap().to_be_bytes()[1..]);
    msg.extend(body);
    msg
}

/// `tickets` session tickets in 3000 B records, so every record ends inside a ticket and
/// rustls must keep all of them until the last; then "hello" and close_notify. Returns the
/// wire size of the ticket records, which rustls retains whole.
fn chained_tickets(tickets: usize) -> (TlsTx<TestTx>, Stream, usize) {
    let mut stream = Stream::default();
    let (tx, mut sealer) = Sealer::new(connect(None), &mut stream);
    let chain: Vec<u8> = (0..tickets).flat_map(|_| ticket(4000)).collect();
    let at = stream.bytes.len();
    for record in chain.chunks(3000) {
        sealer.seal(ContentType::Handshake, record, &mut stream);
    }
    let retained = stream.bytes.len() - at;
    let wire = sealer.seal(ContentType::ApplicationData, b"hello", &mut stream);
    stream.records.push(Sent {
        wire,
        plaintext: b"hello".to_vec(),
    });
    sealer.seal(ContentType::Alert, &[1, 0], &mut stream);
    (tx, stream, retained)
}

/// rustls keeps every record of a chain of handshake messages that never ends at a record
/// boundary. Up to 0xffff retained bytes (the bound of rustls's buffered API) the chain is
/// accepted; beyond, it is an error, whatever the framing.
#[test]
fn retained_handshake_records_are_bounded() {
    for every_byte in [false, true] {
        let cuts = |stream: &Stream| -> Vec<usize> {
            if every_byte {
                (1..stream.bytes.len()).collect()
            } else {
                vec![]
            }
        };

        let (mut tx, stream, retained) = chained_tickets(10);
        assert!(retained < 0xffff);
        let cuts_below = cuts(&stream);
        let mut received = receive(&mut tx, split(&stream.bytes, &cuts_below));
        assert_eq!(received.error, None);
        assert_received(&received.got, &stream.records, &cuts_below);
        assert_eq!(received.rx.fin(&mut tx), Ok(()));

        let (mut tx, stream, retained) = chained_tickets(20);
        assert!(retained > 0xffff);
        let cuts = cuts(&stream);
        let received = receive(&mut tx, split(&stream.bytes, &cuts));
        assert!(received.got.is_empty());
        assert_eq!(
            received.error,
            Some(Error::Tls(rustls::Error::InvalidMessage(
                rustls::InvalidMessage::MessageTooLarge
            )))
        );
    }
}

/// A frame that counts itself live while held.
struct LiveFrame {
    data: Vec<u8>,
    _live: std::rc::Rc<()>,
}

impl switch_tls::RxFrame for LiveFrame {
    fn payload(&self) -> &[u8] {
        &self.data
    }
    fn payload_mut(&mut self) -> &mut [u8] {
        &mut self.data
    }
    fn rx_timestamp(&self) -> u64 {
        0
    }
    fn advance(&mut self, cnt: usize) {
        self.data.drain(..cnt);
    }
}

/// `discard` with a record's run held in the frame and another record behind it: the frame
/// is released, nothing is current, and `chunk` returns nothing more.
#[test]
fn discard_releases_the_frame_and_the_run() {
    let mut peer = connect(None);
    let mut stream = Stream::default();
    peer.flush(&mut stream);
    peer.send(&mut stream, b"hello");
    peer.send(&mut stream, b"world");
    let live = std::rc::Rc::new(());
    let mut rx: TlsRx<LiveFrame, TestTx> = TlsRx::new();
    rx.push(LiveFrame { data: stream.bytes, _live: live.clone() });
    assert_eq!(rx.chunk(&mut peer.tx).unwrap().unwrap().bytes, b"hello");
    rx.discard();
    assert_eq!(std::rc::Rc::strong_count(&live), 1, "the frame is still held");
    assert_eq!(rx.current(), b"");
    assert!(rx.chunk(&mut peer.tx).unwrap().is_none());
    assert!(!rx.eof());
}

/// A fresh receive half with frame `stamp` holding `data`.
fn pushed(data: Vec<u8>, stamp: u64) -> TlsRx<VecFrame, TestTx> {
    let mut rx = TlsRx::new();
    rx.push(VecFrame::new(data, stamp));
    rx
}

/// The run contract: `chunk` again returns the same unconsumed bytes, with the caller's
/// changes; `consume` advances within the record; the next record comes only once the run is
/// used up.
#[test]
fn a_run_is_returned_again_until_consumed() {
    let mut peer = connect(None);
    let mut stream = Stream::default();
    peer.flush(&mut stream);
    peer.send(&mut stream, b"hello");
    peer.send(&mut stream, b"world");
    let mut rx = pushed(stream.bytes, 0);

    let chunk = rx.chunk(&mut peer.tx).unwrap().unwrap();
    assert_eq!(chunk.bytes, b"hello");
    chunk.bytes[0] = b'H';
    assert_eq!(rx.chunk(&mut peer.tx).unwrap().unwrap().bytes, b"Hello");
    assert_eq!(rx.current(), b"Hello");
    rx.consume(2);
    assert_eq!(rx.current(), b"llo");
    assert_eq!(rx.chunk(&mut peer.tx).unwrap().unwrap().bytes, b"llo");
    rx.consume(3);
    assert_eq!(rx.current(), b"");
    assert_eq!(rx.chunk(&mut peer.tx).unwrap().unwrap().bytes, b"world");
    rx.consume(5);
    assert!(rx.chunk(&mut peer.tx).unwrap().is_none());
    assert_eq!(rx.current(), b"");
}

#[test]
#[should_panic]
fn consume_past_the_run_panics() {
    let mut peer = connect(None);
    let mut stream = Stream::default();
    peer.flush(&mut stream);
    peer.send(&mut stream, b"hi");
    let mut rx = pushed(stream.bytes, 0);
    assert!(rx.chunk(&mut peer.tx).unwrap().is_some());
    rx.consume(3);
}

/// A record straddling frames is decrypted in the scratch buffer: `current()` is exactly that
/// record's plaintext, and stays so until consumed (switch-ws reads validated text back through it).
#[test]
fn current_of_a_straddling_record_is_its_plaintext() {
    let mut peer = connect(None);
    let mut stream = Stream::default();
    peer.flush(&mut stream);
    peer.send(&mut stream, "split €".as_bytes());
    let cut = stream.records[0].wire.start + 3;
    let mut rx = pushed(stream.bytes[..cut].to_vec(), 0);
    assert!(rx.chunk(&mut peer.tx).unwrap().is_none());
    rx.push(VecFrame::new(stream.bytes[cut..].to_vec(), 1));
    assert_eq!(rx.chunk(&mut peer.tx).unwrap().unwrap().bytes, "split €".as_bytes());
    assert_eq!(rx.current(), "split €".as_bytes());
    assert_eq!(rx.chunk(&mut peer.tx).unwrap().unwrap().rx_timestamp, 0);
    assert_eq!(rx.current(), "split €".as_bytes());
    rx.consume(6);
    assert_eq!(rx.current(), "€".as_bytes());
}

/// A post-handshake Handshake record declaring a payload over 64 KiB fails cleanly with
/// `HandshakePayloadTooLarge` without panicking when collecting alerts.
#[test]
fn oversized_post_handshake_message_returns_error_without_panicking() {
    let mut stream = Stream::default();
    let (mut tx, mut sealer) = Sealer::new(connect(None), &mut stream);
    // HandshakeType::NewSessionTicket (4) with 24-bit length 0x01_00_00 (65536 > 65535).
    sealer.seal(ContentType::Handshake, &[4, 0x01, 0x00, 0x00], &mut stream);

    let received = receive(&mut tx, vec![stream.bytes]);
    assert!(received.got.is_empty());
    assert_eq!(
        received.error,
        Some(Error::Tls(rustls::Error::InvalidMessage(
            rustls::InvalidMessage::HandshakePayloadTooLarge,
        )))
    );
}

/// A malformed post-handshake message split across records (`held > 0`) fails `process_msg`
/// cleanly and queues exactly one fatal alert without re-deframing held bytes.
#[test]
fn split_invalid_post_handshake_message_queues_single_alert() {
    let mut stream = Stream::default();
    let peer = connect(None);
    let wire = peer.wire.clone();
    let (mut tx, mut sealer) = Sealer::new(peer, &mut stream);
    // Split a KeyUpdate (type 24, length 1, invalid value 2) across two records so rustls
    // holds the first record (`held > 0`) before failing `process_msg` on the second.
    sealer.seal(ContentType::Handshake, &[24, 0x00], &mut stream);
    let cut = stream.bytes.len();
    sealer.seal(ContentType::Handshake, &[0x00, 0x01, 0x02], &mut stream);

    let received = receive(&mut tx, split(&stream.bytes, &[cut]));
    assert!(received.got.is_empty());
    assert!(
        matches!(received.error, Some(Error::Tls(_))),
        "expected TLS error, got {:?}",
        received.error
    );
    assert!(tx.has_pending(), "expected a queued fatal alert");
    let f = ready(tx.alloc()).unwrap();
    let alert = tx.take_pending(f).unwrap().expect("the alert");
    tx.try_send(alert).unwrap();
    assert!(!tx.has_pending(), "expected only one alert");
    // Exactly one TLS 1.3 encrypted alert record: 5 B header + 2 B alert + 1 B type + 16 B tag.
    assert_eq!(wire.sent.borrow().len(), 5 + 2 + 1 + 16);
}

fn owned_rx_frame(bytes: &[u8], releases: &std::rc::Rc<std::cell::Cell<usize>>) -> switch_frame::OwnedFrame {
    use std::cell::Cell;
    use std::ptr::{NonNull, addr_of_mut};
    use std::rc::Rc;

    #[repr(C)]
    struct HeapBuf {
        refs: u16,
        data: [u8; 4096],
        releases: Rc<Cell<usize>>,
    }
    unsafe extern "C" fn release(rc: NonNull<u16>, _: *mut ()) {
        let b = unsafe { Box::from_raw(rc.as_ptr().cast::<HeapBuf>()) };
        b.releases.set(b.releases.get() + 1);
    }

    assert!(bytes.len() <= 4096);
    let mut buf = Box::new(HeapBuf {
        refs: 1,
        data: [0; 4096],
        releases: releases.clone(),
    });
    buf.data[..bytes.len()].copy_from_slice(bytes);
    let ptr = Box::into_raw(buf);
    unsafe {
        let rc = NonNull::new_unchecked(addr_of_mut!((*ptr).refs));
        let data_off = (core::mem::offset_of!(HeapBuf, data) - core::mem::offset_of!(HeapBuf, refs)) as u32;
        switch_frame::OwnedFrame::from_raw_parts(
            rc,
            data_off,
            u32::try_from(bytes.len()).unwrap(),
            release,
            std::ptr::null_mut(),
        )
    }
}

/// A single TLS record inside one `OwnedFrame` hands out its plaintext as a zero-copy
/// `ImmutableFrame`, releasing the backing buffer only after the returned handle drops.
#[test]
fn single_record_take_frame_is_zero_copy() {
    let mut peer = connect(None);
    let mut tickets = Stream::default();
    peer.flush(&mut tickets);
    let mut rx: TlsRx<switch_frame::OwnedFrame, TestTx> = TlsRx::new();
    let releases = std::rc::Rc::new(std::cell::Cell::new(0));
    rx.push(owned_rx_frame(&tickets.bytes, &releases));
    assert!(rx.chunk_slice(&mut peer.tx).unwrap().is_none());
    assert_eq!(releases.get(), 1);

    let mut stream = Stream::default();
    peer.send(&mut stream, b"zero-copy tls payload");
    let frame = owned_rx_frame(&stream.bytes, &releases);
    let base_ptr = frame.as_ptr();
    rx.push(frame);
    let chunk = rx.chunk_slice(&mut peer.tx).unwrap().unwrap();
    assert_eq!(chunk.bytes.as_slice(), b"zero-copy tls payload");
    let len = chunk.bytes.as_slice().len();

    let taken = rx.take_frame(len).expect("single-record OwnedFrame yields ImmutableFrame");
    assert_eq!(&*taken, b"zero-copy tls payload");
    // Points directly into the original RX buffer (5 B TLS record header ahead of plaintext).
    assert_eq!(taken.as_ptr(), unsafe { base_ptr.add(5) });
    assert_eq!(releases.get(), 1);
    assert!(rx.chunk_slice(&mut peer.tx).unwrap().is_none());
    assert_eq!(releases.get(), 1);
    drop(taken);
    assert_eq!(releases.get(), 2);
}

/// Multiple logical messages packed inside a single TLS record all return zero-copy
/// `ImmutableFrame` slices sharing the same backing RX frame; `release` runs once after all drop.
#[test]
fn multiple_ws_messages_in_one_tls_record_share_single_rx_frame() {
    let mut peer = connect(None);
    let mut tickets = Stream::default();
    peer.flush(&mut tickets);
    let mut rx: TlsRx<switch_frame::OwnedFrame, TestTx> = TlsRx::new();
    let releases = std::rc::Rc::new(std::cell::Cell::new(0));
    rx.push(owned_rx_frame(&tickets.bytes, &releases));
    assert!(rx.chunk_slice(&mut peer.tx).unwrap().is_none());

    let mut stream = Stream::default();
    peer.send(&mut stream, b"AAfirstBBsecondCCthird");
    rx.push(owned_rx_frame(&stream.bytes, &releases));

    let mut slices = Vec::new();
    for (hdr, body) in [(2, b"first".as_slice()), (2, b"second".as_slice()), (2, b"third".as_slice())] {
        let c = rx.chunk_slice(&mut peer.tx).unwrap().unwrap();
        assert!(c.bytes.as_slice().len() >= hdr + body.len());
        rx.consume(hdr);
        let s = rx.take_frame(body.len()).expect("zero-copy slice inside frozen record");
        assert_eq!(&*s, body);
        slices.push(s);
    }
    assert!(rx.chunk_slice(&mut peer.tx).unwrap().is_none());
    // All 3 slices share the backing buffer: release has not fired yet.
    assert_eq!(releases.get(), 1);
    drop(slices.pop());
    drop(slices.pop());
    assert_eq!(releases.get(), 1);
    drop(slices.pop());
    assert_eq!(releases.get(), 2);
}

/// A frame holding two coalesced TLS records falls back to `None` on the first record (keeping
/// unique mutable ownership for decrypting the second) and returns `Some(ImmutableFrame)` on
/// the final record.
#[test]
fn multi_record_frame_falls_back_cleanly_without_aliasing() {
    let mut peer = connect(None);
    let mut tickets = Stream::default();
    peer.flush(&mut tickets);
    let mut rx: TlsRx<switch_frame::OwnedFrame, TestTx> = TlsRx::new();
    let releases = std::rc::Rc::new(std::cell::Cell::new(0));
    rx.push(owned_rx_frame(&tickets.bytes, &releases));
    assert!(rx.chunk_slice(&mut peer.tx).unwrap().is_none());

    let mut stream = Stream::default();
    peer.send(&mut stream, b"record-one");
    peer.send(&mut stream, b"record-two");
    rx.push(owned_rx_frame(&stream.bytes, &releases));

    // Record 1: trailing undecrypted record follows -> take_frame returns None without consuming.
    let c1 = rx.chunk_slice(&mut peer.tx).unwrap().unwrap();
    assert_eq!(c1.bytes.as_slice(), b"record-one");
    assert!(rx.take_frame(10).is_none());
    assert_eq!(rx.current(), b"record-one");
    rx.consume(10);

    // Record 2 (final record): no undecrypted bytes follow -> zero-copy ImmutableFrame!
    let c2 = rx.chunk_slice(&mut peer.tx).unwrap().unwrap();
    assert_eq!(c2.bytes.as_slice(), b"record-two");
    let f2 = rx.take_frame(10).expect("final record in multi-record frame yields ImmutableFrame");
    assert_eq!(&*f2, b"record-two");
    assert!(rx.chunk_slice(&mut peer.tx).unwrap().is_none());
    assert_eq!(releases.get(), 1);
    drop(f2);
    assert_eq!(releases.get(), 2);
}


