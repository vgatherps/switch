use core::marker::PhantomData;
use core::ops::Range;

use rustls::unbuffered::{ConnectionState, UnbufferedStatus};
use switch_frame::ImmutableFrame;

use crate::{Chunk, ChunkSlice, Error, FrameTx, RxChunk, RxFrame, TlsTx, encode_into};

const HEADER_LEN: usize = 5;

/// Largest TLS 1.3 record body on the wire: 2^14 B of plaintext plus 256 B of expansion
/// (RFC 8446 §5.2). rustls's own header check allows up to 18431 B.
const MAX_CIPHERTEXT_LEN: usize = (1 << 14) + 256;

/// Largest TLS 1.3 record on the wire. The scratch buffer is allocated at this size when first
/// used (a record straddling frames), then kept.
const MAX_RECORD_LEN: usize = HEADER_LEN + MAX_CIPHERTEXT_LEN;

/// Room for one whole record in `scratch`, reserved on its first use and kept (a handshake
/// message being joined may grow it further, up to `MAX_RETAINED_LEN`).
fn reserve_record(scratch: &mut Vec<u8>) {
    if scratch.capacity() < MAX_RECORD_LEN {
        scratch.reserve_exact(MAX_RECORD_LEN - scratch.len());
    }
}

/// Most bytes rustls may need kept: the records of a handshake message still being joined plus
/// the next record. rustls's buffered API stops reading at the same bound while joining
/// (`MAX_HANDSHAKE_SIZE` in msgs/deframer/buffers.rs); without it, a peer that always leaves a
/// handshake message open grows the scratch buffer without limit.
const MAX_RETAINED_LEN: usize = 0xffff;

#[derive(Debug)]
enum State {
    Open,
    /// The peer sent close_notify; later bytes are ignored (RFC 8446 §6.1).
    Closed,
    Failed(Error),
}

/// Where the current run's bytes are.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Src {
    Frame,
    Scratch,
}

/// The unconsumed plaintext of the record the last `chunk` returned.
#[derive(Debug)]
struct Run {
    src: Src,
    at: Range<usize>,
    stamp: u64,
}

impl Run {
    const NONE: Run = Run {
        src: Src::Scratch,
        at: 0..0,
        stamp: 0,
    };
}

enum FrameSlot<F> {
    Empty,
    /// Sole mutable owner, required for in-place TLS record decryption.
    Owned(F),
    /// Frozen read-only tail of an already-decrypted final record; supports O(1) `split_to`.
    Frozen(ImmutableFrame),
}

/// Receive half of a TLS 1.3 client connection, fed with frames in stream order; each run it
/// hands out is one record's plaintext.
///
/// The rustls connection lives in [`TlsTx`], which each call borrows. Records rustls wants
/// sent while receiving (the alert after an error) wait in the send half for
/// [`TlsTx::take_pending`], and a receive error stops the send half too.
///
/// A record that lies inside one frame is decrypted in place, and its run is a slice of that
/// frame. A record that straddles frames is copied into a buffer the receive half keeps, and
/// decrypted there.
pub struct TlsRx<F, L> {
    frame: FrameSlot<F>,
    /// A record straddling frames, after the `seen` bytes.
    scratch: Vec<u8>,
    /// Stamp of the frame holding the first byte of the record after the `seen` bytes in
    /// `scratch`.
    scratch_stamp: u64,
    seen: usize,
    run: Run,
    /// Bytes at the front of the source taken by the run's record; dropped once the run is
    /// used up.
    returned: usize,
    state: State,
    _tx: PhantomData<fn(&mut TlsTx<L>)>,
}

impl<F: RxFrame, L: FrameTx> Default for TlsRx<F, L> {
    fn default() -> Self {
        Self::new()
    }
}

impl<F: RxFrame, L: FrameTx> TlsRx<F, L> {
    /// A receive half with nothing buffered, for a connection whose handshake left no bytes
    /// over.
    pub fn new() -> Self {
        Self {
            frame: FrameSlot::Empty,
            scratch: Vec::new(),
            scratch_stamp: 0,
            seen: 0,
            run: Run::NONE,
            returned: 0,
            state: State::Open,
            _tx: PhantomData,
        }
    }

    /// Starts with `leftover`, bytes after the handshake that rustls has not processed (the
    /// start of a record), from a frame stamped `stamp`.
    #[cfg(feature = "switch-net")]
    pub(crate) fn with_leftover(leftover: &[u8], stamp: u64) -> Self {
        let mut rx = Self::new();
        if !leftover.is_empty() {
            reserve_record(&mut rx.scratch);
        }
        rx.scratch.extend_from_slice(leftover);
        rx.scratch_stamp = stamp;
        rx
    }

    /// The peer closed the stream with close_notify.
    pub fn eof(&self) -> bool {
        matches!(self.state, State::Closed)
    }

    /// The transport ended (TCP FIN); call once `chunk` returns `Ok(None)`. `Ok` iff the peer
    /// sent close_notify first; otherwise the stream was truncated, which stops sending too.
    pub fn fin(&mut self, tx: &mut TlsTx<L>) -> Result<(), Error> {
        match &self.state {
            State::Open => {
                self.end(tx, State::Failed(Error::Truncated));
                Err(Error::Truncated)
            }
            State::Closed => Ok(()),
            State::Failed(e) => Err(e.clone()),
        }
    }

    /// Decrypts records until one has plaintext; `false` if more frames are needed or the
    /// stream ended.
    fn next_run(&mut self, tx: &mut TlsTx<L>) -> Result<bool, Error> {
        loop {
            match &self.state {
                State::Open => {}
                State::Closed => return Ok(false),
                State::Failed(e) => return Err(e.clone()),
            }

            if !self.scratch.is_empty() {
                if self.scratch.len() >= self.seen + HEADER_LEN
                    && let Some(state) = check_bounds(&self.scratch, self.seen)
                {
                    self.end(tx, state);
                    continue;
                }
                let (gathered, target) = self.gather();
                match gathered {
                    Gathered::NeedFrame => return Ok(false),
                    Gathered::Header => {
                        let state = check_bounds(&self.scratch, self.seen)
                            .or_else(|| check_header(tx, &mut self.scratch[..target]));
                        if let Some(state) = state {
                            self.end(tx, state);
                        }
                    }
                    Gathered::Record => match process(tx, &mut self.scratch[..target]) {
                        Step::Record {
                            consumed,
                            start,
                            len,
                        } => {
                            self.start_run(Src::Scratch, target, consumed, start..start + len);
                            self.run.stamp = self.scratch_stamp;
                            return Ok(true);
                        }
                        Step::NeedMore { consumed } => {
                            self.scratch.drain(..consumed);
                            self.seen = target - consumed;
                        }
                        Step::End(state) => self.end(tx, state),
                    },
                }
                continue;
            }

            let FrameSlot::Owned(frame) = &mut self.frame else {
                return Ok(false);
            };
            let available = frame.payload().len();
            if available == 0 {
                self.frame = FrameSlot::Empty;
                return Ok(false);
            }
            if available >= self.seen + HEADER_LEN
                && let Some(state) = check_bounds(frame.payload(), self.seen)
            {
                self.end(tx, state);
                continue;
            }
            let Some(end) = record_end(frame.payload(), self.seen) else {
                // the record straddles frames: let rustls check its header, if here, before
                // gathering it in `scratch`
                let header_end = self.seen + HEADER_LEN;
                if available >= header_end {
                    let header = &mut frame.payload_mut()[..header_end];
                    if let Some(state) = check_header(tx, header) {
                        self.end(tx, state);
                        continue;
                    }
                }
                reserve_record(&mut self.scratch);
                self.scratch.extend_from_slice(frame.payload());
                self.scratch_stamp = frame.rx_timestamp();
                self.frame = FrameSlot::Empty;
                return Ok(false);
            };
            match process(tx, &mut frame.payload_mut()[..end]) {
                Step::Record {
                    consumed,
                    start,
                    len,
                } => {
                    let stamp = frame.rx_timestamp();
                    self.start_run(Src::Frame, end, consumed, start..start + len);
                    self.run.stamp = stamp;
                    return Ok(true);
                }
                Step::NeedMore { consumed } => {
                    frame.advance(consumed);
                    self.seen = end - consumed;
                }
                Step::End(state) => self.end(tx, state),
            }
        }
    }

    /// Makes the record rustls returned from the first `end` bytes of the source the run.
    fn start_run(&mut self, src: Src, end: usize, consumed: usize, at: Range<usize>) {
        // rustls rejects application data between the records of a handshake message, so
        // nothing before the record is still held
        assert_eq!(consumed, end, "rustls returned a record behind held bytes");
        self.seen = 0;
        self.returned = consumed;
        self.run = Run { src, at, stamp: 0 };
    }

    /// Drops the used-up run: its record's bytes in the source.
    fn drop_run(&mut self) {
        let returned = core::mem::take(&mut self.returned);
        match self.run.src {
            Src::Frame => match &mut self.frame {
                FrameSlot::Owned(f) => {
                    f.advance(returned);
                    if f.payload().is_empty() {
                        self.frame = FrameSlot::Empty;
                    }
                }
                FrameSlot::Frozen(_) => {
                    self.frame = FrameSlot::Empty;
                }
                FrameSlot::Empty => {}
            },
            Src::Scratch => {
                self.scratch.drain(..returned);
            }
        }
        self.run = Run::NONE;
    }

    fn run_chunk(&mut self) -> Chunk<'_> {
        let at = self.run.at.clone();
        match self.run.src {
            Src::Frame => {
                if matches!(self.frame, FrameSlot::Frozen(_)) {
                    let FrameSlot::Frozen(frame) =
                        core::mem::replace(&mut self.frame, FrameSlot::Empty)
                    else {
                        unreachable!()
                    };
                    let len = frame.len();
                    self.scratch.clear();
                    self.scratch.extend_from_slice(&frame);
                    self.run.src = Src::Scratch;
                    self.run.at = 0..len;
                    self.returned = len;
                    return Chunk {
                        bytes: &mut self.scratch[0..len],
                        rx_timestamp: self.run.stamp,
                    };
                }
                let FrameSlot::Owned(frame) = &mut self.frame else {
                    unreachable!("the run's frame")
                };
                Chunk {
                    bytes: &mut frame.payload_mut()[at],
                    rx_timestamp: self.run.stamp,
                }
            }
            Src::Scratch => Chunk {
                bytes: &mut self.scratch[at],
                rx_timestamp: self.run.stamp,
            },
        }
    }

    fn run_chunk_slice(&mut self) -> RxChunk<'_> {
        let at = self.run.at.clone();
        let bytes = match self.run.src {
            Src::Frame => match &mut self.frame {
                FrameSlot::Owned(frame) => ChunkSlice::Mut(&mut frame.payload_mut()[at]),
                FrameSlot::Frozen(frame) => ChunkSlice::Shared(frame),
                FrameSlot::Empty => unreachable!("the run's frame"),
            },
            Src::Scratch => ChunkSlice::Mut(&mut self.scratch[at]),
        };
        RxChunk {
            bytes,
            rx_timestamp: self.run.stamp,
        }
    }

    /// Appends bytes of the current frame to `scratch` up to the end of the next record's
    /// header, or once that is there, up to the end of the record. Returns what `scratch`
    /// holds up to the returned length.
    fn gather(&mut self) -> (Gathered, usize) {
        let header_end = self.seen + HEADER_LEN;
        let (target, gathered) = if self.scratch.len() < header_end {
            (header_end, Gathered::Header)
        } else {
            (body_end(&self.scratch, self.seen), Gathered::Record)
        };
        if self.scratch.len() < target {
            let FrameSlot::Owned(frame) = &mut self.frame else {
                return (Gathered::NeedFrame, target);
            };
            let available = frame.payload();
            let n = available.len().min(target - self.scratch.len());
            if self.scratch.len() == self.seen && n > 0 {
                self.scratch_stamp = frame.rx_timestamp();
            }
            reserve_record(&mut self.scratch);
            self.scratch.extend_from_slice(&available[..n]);
            frame.advance(n);
            if frame.payload().is_empty() {
                self.frame = FrameSlot::Empty;
            }
            if self.scratch.len() < target {
                return (Gathered::NeedFrame, target);
            }
        }
        (gathered, target)
    }

    /// Latches `state`; an error also stops the send half.
    fn end(&mut self, tx: &mut TlsTx<L>, state: State) {
        if let State::Failed(e) = &state {
            tx.fail(e.clone());
        }
        self.state = state;
        self.discard();
    }

    /// Drops the buffered frame, any partly received record and the current plaintext without
    /// changing whether the stream is open, closed or failed. A failed stream keeps returning
    /// its error. Push nothing afterwards.
    pub fn discard(&mut self) {
        self.frame = FrameSlot::Empty;
        self.scratch.clear();
        self.seen = 0;
        self.run = Run::NONE;
        self.returned = 0;
    }

    fn ensure_run(&mut self, tx: &mut TlsTx<L>) -> Result<bool, Error> {
        if self.run.at.is_empty() {
            self.drop_run();
            let found = self.next_run(tx);
            // what rustls holds and wants sent must be visible to the send half now. It queues
            // a record on receive only rarely (close_notify at receive sequence exhaustion), and
            // a ReadTraffic state is handed out before it: collect when something is queued
            // (`wants_write`), or this step already encoded a record (its transmission may still
            // be pending in rustls); otherwise skip the extra rustls call.
            if self.seen > 0 || !tx.held_is_empty() {
                tx.hold(&self.scratch[..self.seen]);
            }
            if tx.conn.wants_write() || !tx.pending.is_empty() {
                tx.collect();
            }
            return found;
        }
        Ok(true)
    }
}

impl<F: RxFrame, L: FrameTx> TlsRx<F, L> {
    /// Hands over the next frame. Allowed only after `chunk` returned `Ok(None)`; panics if the
    /// current frame still holds unprocessed bytes. Frames pushed after close_notify or an error
    /// are dropped.
    pub fn push(&mut self, frame: F) {
        assert!(
            matches!(self.frame, FrameSlot::Empty),
            "push before chunk returned None: the current frame still holds unprocessed bytes"
        );
        if matches!(self.state, State::Open) {
            self.frame = FrameSlot::Owned(frame);
        }
    }

    /// The unconsumed plaintext of the current record, else the next record's, decrypted now;
    /// `Ok(None)` if more frames are needed or the peer has closed (see [`TlsRx::eof`]). A run
    /// borrows `self`, so the next `chunk` cannot run while it is held. After an error, every
    /// call returns the same error.
    pub fn chunk(&mut self, tx: &mut TlsTx<L>) -> Result<Option<Chunk<'_>>, Error> {
        if !self.ensure_run(tx)? {
            return Ok(None);
        }
        Ok(Some(self.run_chunk()))
    }

    /// Like [`TlsRx::chunk`], returning a [`ChunkSlice::Shared`] view when the current record
    /// has already been frozen by [`TlsRx::take_frame`], avoiding any copy.
    pub fn chunk_slice(&mut self, tx: &mut TlsTx<L>) -> Result<Option<RxChunk<'_>>, Error> {
        if !self.ensure_run(tx)? {
            return Ok(None);
        }
        Ok(Some(self.run_chunk_slice()))
    }

    /// Takes the next `len` bytes of the current plaintext run as a zero-copy [`ImmutableFrame`],
    /// advancing the run past them.
    ///
    /// Returns `Some(frame)` when the current run lives in an `OwnedFrame`-backed RX buffer and
    /// no undecrypted TLS records follow it in that buffer (a single-record TCP frame, or the
    /// final record of a coalesced TCP frame). If multiple messages share that record, the frame
    /// stays frozen read-only so subsequent `take_frame` calls also return zero-copy slices of it.
    ///
    /// Returns `None` without consuming any bytes when the record lives in `scratch`, when more
    /// undecrypted TLS records follow in the same frame, or when `F` is not backed by an
    /// `OwnedFrame`.
    pub fn take_frame(&mut self, len: usize) -> Option<ImmutableFrame> {
        assert!(len <= self.run.at.len(), "take_frame past the current run");
        if self.run.src != Src::Frame {
            return None;
        }
        match &mut self.frame {
            FrameSlot::Frozen(frame) => {
                self.run.at.start += len;
                if len == frame.len() {
                    let FrameSlot::Frozen(out) =
                        core::mem::replace(&mut self.frame, FrameSlot::Empty)
                    else {
                        unreachable!()
                    };
                    self.returned = 0;
                    self.run = Run::NONE;
                    Some(out)
                } else {
                    Some(frame.split_to(len))
                }
            }
            FrameSlot::Owned(f) => {
                // Only freeze if no undecrypted TLS bytes follow this record in `f`.
                if self.returned != f.payload().len() {
                    return None;
                }
                let FrameSlot::Owned(f) = core::mem::replace(&mut self.frame, FrameSlot::Empty)
                else {
                    unreachable!()
                };
                let owned = match f.into_frame() {
                    Ok(owned) => owned,
                    Err(f) => {
                        self.frame = FrameSlot::Owned(f);
                        return None;
                    }
                };
                let mut frozen = owned.freeze().slice(self.run.at.clone());
                self.run.at.start += len;
                let out = if len == frozen.len() {
                    self.returned = 0;
                    self.run = Run::NONE;
                    frozen
                } else {
                    let out = frozen.split_to(len);
                    self.frame = FrameSlot::Frozen(frozen);
                    out
                };
                Some(out)
            }
            FrameSlot::Empty => None,
        }
    }

    /// The unconsumed plaintext of the run the last `chunk` returned (empty if none): exactly
    /// those bytes, unchanged, until the next `chunk` or `push`.
    pub fn current(&self) -> &[u8] {
        let at = self.run.at.clone();
        match self.run.src {
            Src::Frame => match &self.frame {
                FrameSlot::Owned(frame) => &frame.payload()[at],
                FrameSlot::Frozen(frame) => frame,
                FrameSlot::Empty => &[],
            },
            Src::Scratch => &self.scratch[at],
        }
    }

    /// Marks the first `n` bytes of `current()` consumed. Panics if `n` is more than
    /// `current().len()`.
    pub fn consume(&mut self, n: usize) {
        assert!(n <= self.run.at.len(), "consume past the current run");
        self.run.at.start += n;
        if self.run.src == Src::Frame {
            if let FrameSlot::Frozen(frame) = &mut self.frame {
                frame.advance(n);
                if frame.is_empty() {
                    self.frame = FrameSlot::Empty;
                    self.returned = 0;
                    self.run = Run::NONE;
                }
            } else if self.run.at.is_empty() {
                self.drop_run();
            }
        }
    }
}

enum Gathered {
    NeedFrame,
    /// `scratch` holds, up to the target, the header of a record whose body is still to come.
    Header,
    /// `scratch` holds, up to the target, a whole record.
    Record,
}

/// End of the record starting at `start` in `buf`, given its header is there.
fn body_end(buf: &[u8], start: usize) -> usize {
    start + HEADER_LEN + usize::from(u16::from_be_bytes([buf[start + 3], buf[start + 4]]))
}

/// End of the record starting at `start` in `buf`, if the whole record is there.
fn record_end(buf: &[u8], start: usize) -> Option<usize> {
    if buf.len() < start + HEADER_LEN {
        return None;
    }
    let end = body_end(buf, start);
    (end <= buf.len()).then_some(end)
}

enum Step {
    /// A record's plaintext lies at `start..start + len`; `consumed` bytes from the front are
    /// done with once it has been read.
    Record {
        consumed: usize,
        start: usize,
        len: usize,
    },
    /// rustls processed `consumed` bytes from the front and needs more after the rest.
    NeedMore {
        consumed: usize,
    },
    End(State),
}

/// Runs rustls over `buf`, which starts with the bytes rustls holds, until it returns a
/// record, needs more bytes, or ends the stream. Records rustls wants sent on the way go to the
/// send half.
fn process<L: FrameTx>(tx: &mut TlsTx<L>, buf: &mut [u8]) -> Step {
    let base = buf.as_ptr() as usize;
    let mut done = 0;
    loop {
        let UnbufferedStatus { discard, state } = tx.conn.process_tls_records(&mut buf[done..]);
        match state {
            Ok(ConnectionState::ReadTraffic(mut traffic)) => {
                return match traffic.next_record().expect("ReadTraffic holds a record") {
                    Ok(record) => Step::Record {
                        consumed: done + discard + record.discard,
                        start: record.payload.as_ptr() as usize - base,
                        len: record.payload.len(),
                    },
                    Err(e) => Step::End(State::Failed(Error::Tls(e))),
                };
            }
            Ok(ConnectionState::WriteTraffic(_)) => {
                return Step::NeedMore {
                    consumed: done + discard,
                };
            }
            Ok(ConnectionState::PeerClosed) => return Step::End(State::Closed),
            Ok(ConnectionState::EncodeTlsData(mut data)) => encode_into(&mut tx.pending, &mut data),
            Ok(ConnectionState::TransmitTlsData(data)) => data.done(),
            Ok(state) => panic!("rustls produced {state:?} while receiving after the handshake"),
            Err(e) => {
                // Collect the alert rustls queued for the error, if any. rustls hands queued
                // records out before deframing; once they are gone it would deframe again, so
                // stop there.
                while tx.conn.wants_write() {
                    match tx.conn.process_tls_records(&mut []).state {
                        Ok(ConnectionState::EncodeTlsData(mut data)) => {
                            encode_into(&mut tx.pending, &mut data)
                        }
                        other => {
                            unreachable!("rustls holds records to send but produced {other:?}")
                        }
                    }
                }
                return Step::End(State::Failed(Error::Tls(e)));
            }
        }
        done += discard;
    }
}

/// Checks the length in the complete header of the record at `start` in `buf`, before its body
/// is gathered: the bytes rustls would need kept. Returns the end state on rejection. A record
/// over 2^14 + 256 B is rustls's to refuse, once whole, so that it sends record_overflow.
fn check_bounds(buf: &[u8], start: usize) -> Option<State> {
    (body_end(buf, start) > MAX_RETAINED_LEN).then(|| {
        State::Failed(Error::Tls(rustls::Error::InvalidMessage(rustls::InvalidMessage::MessageTooLarge)))
    })
}

/// Gives rustls `buf`, which ends with the header of a record whose body has not arrived, so
/// it rejects a bad header before the body is gathered. Returns the end state on rejection.
fn check_header<L: FrameTx>(tx: &mut TlsTx<L>, buf: &mut [u8]) -> Option<State> {
    match process(tx, buf) {
        Step::NeedMore { consumed } => {
            assert_eq!(consumed, 0, "rustls consumed part of an incomplete record");
            None
        }
        Step::End(state) => Some(state),
        Step::Record { .. } => unreachable!("rustls returned an incomplete record"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_end_needs_header_and_body() {
        let buf = [9, 9, 0x17, 0x03, 0x03, 0x00, 0x02, 1, 2, 0x17];
        assert_eq!(record_end(&buf[..6], 2), None);
        assert_eq!(body_end(&buf, 2), 9);
        assert_eq!(record_end(&buf[..8], 2), None);
        assert_eq!(record_end(&buf[..9], 2), Some(9));
        assert_eq!(record_end(&buf, 2), Some(9));
        assert_eq!(record_end(&buf, 9), None);
    }

    #[test]
    fn owned_frame_rx_frame_advance_and_into_frame() {
        use core::cell::Cell;
        use core::ptr::{NonNull, addr_of_mut};
        use std::rc::Rc;

        #[repr(C)]
        struct Buf {
            refs: u16,
            data: [u8; 16],
            releases: Rc<Cell<usize>>,
        }
        unsafe extern "C" fn release(rc: NonNull<u16>, _: *mut ()) {
            let b = unsafe { Box::from_raw(rc.as_ptr().cast::<Buf>()) };
            b.releases.set(b.releases.get() + 1);
        }

        let releases = Rc::new(Cell::new(0));
        let ptr = Box::into_raw(Box::new(Buf {
            refs: 1,
            data: *b"0123456789abcdef",
            releases: releases.clone(),
        }));
        let mut frame = unsafe {
            let rc = NonNull::new_unchecked(addr_of_mut!((*ptr).refs));
            let data_off = (core::mem::offset_of!(Buf, data) - core::mem::offset_of!(Buf, refs)) as u32;
            switch_frame::OwnedFrame::from_raw_parts(rc, data_off, 16, release, core::ptr::null_mut())
        };
        RxFrame::advance(&mut frame, 4);
        assert_eq!(RxFrame::payload(&frame), b"456789abcdef");
        RxFrame::payload_mut(&mut frame)[0] = b'Z';
        let owned = RxFrame::into_frame(frame).expect("OwnedFrame returns Ok");
        let mut imm = owned.freeze();
        let head = imm.split_to(4);
        assert_eq!(&*head, b"Z567");
        assert_eq!(&*imm, b"89abcdef");
        drop(head);
        assert_eq!(releases.get(), 0);
        drop(imm);
        assert_eq!(releases.get(), 1);
    }
}
