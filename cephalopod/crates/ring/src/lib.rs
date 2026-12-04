//! Per-CPU shared-memory rings that carry records from many threads and processes to one
//! consumer. One shared file holds a ring for every possible CPU; a [`Writer`] pushes into the
//! ring of the CPU its thread is running on, so writers never contend, and the single
//! [`Reader`] reads every ring. Used by `ceph-fifo`, which restores each stream's order, and by
//! the daemon's send path: every session holds a `Writer` and the daemon holds the `Reader`.

pub mod proto;

use std::cell::Cell;
use std::io;
use std::mem::offset_of;
use std::os::fd::BorrowedFd;
#[cfg(target_os = "linux")]
use std::path::Path;
use std::path::PathBuf;
use std::ptr;
use std::ptr::NonNull;
use std::slice;
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
use std::sync::atomic::{AtomicU32, AtomicU64};

use ceph_rseq::{
    LEN_OFFSET, Private, RingArgs, SEQ_OFFSET, STREAM_OFFSET, TAG_OFFSET, record_total, tag_for,
};
#[cfg(target_os = "linux")]
use ceph_rseq::{Push, RecordArgs, ThreadArea, push_record};

use shared_memory::{Backing, DoubleMapping, Mapping, page_size_in, unique_name};

const MAGIC: u64 = u64::from_le_bytes(*b"cephring");
const TAILS_OFFSET: usize = 4096;
// Spread initial tag words across L1 cache sets.
const STAGGER: u64 = 128;
const ACTIVE_WORDS: usize = 32;
const ACTIVE_CPUS_CAPACITY: usize = ACTIVE_WORDS * 64;

/// Set in a record's `seq` to mark the stream's last record. Sequence numbers are below 2^63.
pub const END_OF_STREAM: u64 = 1 << 63;

#[repr(C, align(128))]
struct SharedTail(AtomicU64);

#[repr(C, align(128))]
struct ActiveCpus([AtomicU64; ACTIVE_WORDS]);

#[repr(C)]
struct ShmHeader {
    magic: AtomicU64,
    nr_rings: u64,
    ring_size: u64,
    max_record: u64,
    #[cfg_attr(target_os = "linux", allow(dead_code))]
    lock: AtomicU32,
    active_cpus: ActiveCpus,
}

const _: () = {
    assert!(size_of::<SharedTail>() == 128);
    assert!(size_of::<ShmHeader>() <= TAILS_OFFSET);
    assert!(offset_of!(ShmHeader, active_cpus) == 128);
};

/// Layout of the shared file, chosen by the consumer.
pub struct Config {
    /// Bytes per ring: a power of two and a multiple of `dir`'s page size.
    pub ring_size: usize,
    /// The largest record payload, header included for
    /// [`try_push_with_header`](Writer::try_push_with_header); at most `ring_size - 40`.
    pub max_record: usize,
    /// Directory that holds the shared file: `/dev/shm` for normal pages, or a hugetlbfs mount
    /// such as `/dev/hugepages` for huge pages. Ignored on macOS.
    pub dir: PathBuf,
}

/// A committed record's stream, sequence number and payload length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub stream: u64,
    pub seq: u64,
    pub len: usize,
}

/// Why a push was not committed. No record was published.
#[derive(Debug, PartialEq, Eq)]
pub enum PushError {
    /// The ring of the CPU the thread is running on has no room. Space returns after the
    /// consumer has taken records and published its position; retry with the same sequence
    /// number.
    Full,
    /// The record is longer than `max_record`; retrying will not help.
    TooLarge,
}

/// One ring: its double mapping and its two metadata cells.
struct Ring {
    mapping: DoubleMapping,
    private: NonNull<Private>,
    shared_tail: NonNull<AtomicU64>,
}

impl Ring {
    fn at(&self, pos: u64) -> *mut u8 {
        // SAFETY: the mapping aliases its extent twice; the mask keeps the offset in its first half.
        unsafe {
            self.mapping
                .as_ptr()
                .add((pos & (self.mapping.len() as u64 - 1)) as usize)
        }
    }

    fn tag(&self, pos: u64) -> &AtomicU64 {
        // SAFETY: record positions are 8-aligned and `at` returns storage inside the mapping.
        unsafe { &*self.at(pos).add(TAG_OFFSET).cast::<AtomicU64>() }
    }

    fn header(&self, pos: u64, max_record: usize) -> Option<Header> {
        if self.tag(pos).load(Acquire) != tag_for(pos) {
            return None;
        }
        let start = self.at(pos);
        // SAFETY: acquiring the committed tag makes the record header visible.
        let len = unsafe { start.add(LEN_OFFSET).cast::<u64>().read() as usize };
        assert!(len <= max_record, "record length {len} at {pos}");
        // SAFETY: acquiring the committed tag makes the record header visible.
        let stream = unsafe { start.add(STREAM_OFFSET).cast::<u64>().read() };
        // SAFETY: acquiring the committed tag makes the record header visible.
        let seq = unsafe { start.add(SEQ_OFFSET).cast::<u64>().read() };
        Some(Header { stream, seq, len })
    }

    fn private(&self) -> &Private {
        // SAFETY: `private` points into the live metadata mapping owned by the containing `Map`.
        unsafe { self.private.as_ref() }
    }

    fn shared_tail(&self) -> &AtomicU64 {
        // SAFETY: `shared_tail` points into the live metadata mapping owned by the containing `Map`.
        unsafe { self.shared_tail.as_ref() }
    }

    fn args(&self) -> RingArgs {
        RingArgs {
            base: self.mapping.as_ptr(),
            private: self.private.as_ptr(),
            mask: self.mapping.len() as u64 - 1,
            shared_tail: self.shared_tail.as_ptr(),
        }
    }
}

/// The metadata pages of one shm object and its rings.
struct Map {
    meta: Mapping,
    rings: Vec<Ring>,
}

impl Map {
    fn new(fd: BorrowedFd<'_>, nr_rings: usize, ring_size: usize, page: usize) -> io::Result<Map> {
        let meta_bytes = meta_bytes(nr_rings, page)?;
        let private_offset = private_offset(nr_rings)?;
        let meta = Mapping::new(fd, 0, meta_bytes)?;
        let mut map = Map {
            meta,
            rings: Vec::with_capacity(nr_rings),
        };
        for i in 0..nr_rings {
            let offset = meta_bytes + i * ring_size;
            let mapping = DoubleMapping::new(fd, offset, ring_size, true)?;
            let tails = map
                .meta
                .as_ptr()
                .wrapping_add(TAILS_OFFSET)
                .cast::<SharedTail>();
            let private = map
                .meta
                .as_ptr()
                .wrapping_add(private_offset)
                .cast::<Private>();
            // SAFETY: this cell is inside the non-null metadata mapping for index `i`.
            let private = unsafe { NonNull::new_unchecked(private.add(i)) };
            // SAFETY: this cell is inside the non-null metadata mapping for index `i`.
            let shared_tail =
                unsafe { NonNull::new_unchecked(ptr::addr_of!((*tails.add(i)).0).cast_mut()) };
            map.rings.push(Ring {
                mapping,
                private,
                shared_tail,
            });
        }
        Ok(map)
    }
}

struct PollSlot {
    base: *mut u8,
    mask: u64,
    tail: u64,
    /// Payload length of the front record acquired by `peek`, or `usize::MAX` if not peeked.
    peeked_len: Cell<usize>,
}

const _: () = assert!(size_of::<PollSlot>() == 32);

impl PollSlot {
    #[inline]
    fn at(&self, pos: u64) -> *mut u8 {
        // SAFETY: the double mapping aliases its extent twice; masking keeps the offset in its
        // first half.
        unsafe { self.base.add((pos & self.mask) as usize) }
    }

    #[inline]
    fn tag(&self, pos: u64) -> &AtomicU64 {
        // SAFETY: record positions are 8-aligned and `at` returns storage inside the mapping.
        unsafe { &*self.at(pos).add(TAG_OFFSET).cast::<AtomicU64>() }
    }

    #[inline]
    fn header(&self, pos: u64, max_record: usize) -> Option<Header> {
        if self.tag(pos).load(Acquire) != tag_for(pos) {
            return None;
        }
        let start = self.at(pos);
        // SAFETY: acquiring the committed tag makes the record header visible.
        let len = unsafe { start.add(LEN_OFFSET).cast::<u64>().read() as usize };
        assert!(len <= max_record, "record length {len} at {pos}");
        // SAFETY: acquiring the committed tag makes the record header visible.
        let stream = unsafe { start.add(STREAM_OFFSET).cast::<u64>().read() };
        // SAFETY: acquiring the committed tag makes the record header visible.
        let seq = unsafe { start.add(SEQ_OFFSET).cast::<u64>().read() };
        Some(Header { stream, seq, len })
    }
}

/// The consumer: creates the shared file, reads every ring, and removes the file's name when
/// dropped. Writers already attached keep working after that.
///
/// The reader trusts the writers: it reads layout and lengths straight from the shared file.
/// It never writes into a ring.
pub struct Reader {
    map: Map,
    backing: Backing,
    max_record: usize,
    slots: Vec<PollSlot>,
    active_cpus: *const [AtomicU64; ACTIVE_WORDS],
    active_words: usize,
    dirty_mask: Vec<u64>,
    any_dirty: bool,
}

// SAFETY: `Reader` owns its mappings and cursor state; moving it transfers the sole consumer.
unsafe impl Send for Reader {}

/// A committed record, borrowed from its ring.
pub struct Record<'a> {
    pub stream: u64,
    pub seq: u64,
    pub payload: &'a [u8],
}

/// The headers of a ring's committed records, from [`Reader::committed`].
pub struct Committed<'a> {
    ring: &'a Ring,
    pos: u64,
    max_record: usize,
}

impl Iterator for Committed<'_> {
    type Item = Header;

    fn next(&mut self) -> Option<Header> {
        let pos = self.pos;
        let header = self.ring.header(pos, self.max_record)?;
        self.pos = pos + record_total(header.len as u64);
        Some(header)
    }
}

impl Reader {
    /// Creates the shared file in [`Config::dir`] (on macOS, a POSIX shared-memory object, and
    /// `dir` is ignored) with one ring per possible CPU: on Linux, the highest CPU number in
    /// `/sys/devices/system/cpu/possible` plus one; on macOS, one (two with feature `test-util`).
    ///
    /// # Panics
    /// Panics if `ring_size` is not a power of two and a multiple of the page size of `dir`,
    /// or if `max_record` is larger than `ring_size - 40`.
    pub fn create(cfg: Config) -> io::Result<Reader> {
        let Config {
            ring_size,
            max_record,
            dir,
        } = cfg;
        let page = page_size_in(&dir)?;
        assert!(
            ring_size.is_power_of_two() && ring_size % page == 0,
            "ring_size {ring_size} must be a power of two and a multiple of page size {page}"
        );
        // The largest record plus the cleared tag word after it must fit in the ring.
        assert!(
            max_record <= ring_size - ceph_rseq::HEADER_LEN as usize - 8,
            "max_record {max_record} does not fit in ring_size {ring_size}"
        );
        let nr_rings = expected_rings()?;
        // From here on, an error or panic drops `backing`, which unlinks the object.
        let name = unique_name("cph")?;
        #[cfg(target_os = "linux")]
        let backing = Backing::create_file(&dir.join(name))?;
        #[cfg(target_os = "macos")]
        let backing = Backing::create_shm(&name)?;
        let len = backing_len(nr_rings, ring_size, page)?;
        backing.allocate(len)?;
        let map = Map::new(backing.fd(), nr_rings, ring_size, page)?;
        let mut slots = Vec::with_capacity(nr_rings);
        for k in 0..nr_rings {
            let position = k as u64 * STAGGER;
            let ring = &map.rings[k];
            ring.private().head.store(position, Relaxed);
            ring.private().tail.store(position, Relaxed);
            ring.shared_tail().store(position, Relaxed);
            slots.push(PollSlot {
                base: ring.mapping.as_ptr(),
                mask: ring.mapping.len() as u64 - 1,
                tail: position,
                peeked_len: Cell::new(usize::MAX),
            });
        }
        let header = map.meta.as_ptr().cast::<ShmHeader>();
        // SAFETY: the header is in the mapping; writers read the other fields only after seeing
        // `magic`.
        let active_cpus = unsafe {
            (*header).nr_rings = nr_rings as u64;
            (*header).ring_size = ring_size as u64;
            (*header).max_record = max_record as u64;
            for word in &(*header).active_cpus.0 {
                word.store(0, Relaxed);
            }
            (*header).magic.store(MAGIC, Release);
            ptr::addr_of!((*header).active_cpus.0)
        };
        let words = nr_rings.div_ceil(64);
        Ok(Reader {
            map,
            backing,
            max_record,
            slots,
            active_cpus,
            active_words: words.min(ACTIVE_WORDS),
            dirty_mask: vec![0; words],
            any_dirty: false,
        })
    }

    /// The number of rings.
    pub fn nr_rings(&self) -> usize {
        self.slots.len()
    }

    /// The path writers pass to [`Writer::attach`].
    pub fn name(&self) -> &str {
        self.backing.name()
    }

    #[inline]
    fn mark_dirty(&mut self, ring: usize) {
        self.dirty_mask[ring >> 6] |= 1_u64 << (ring & 63);
        self.any_dirty = true;
    }

    /// Appends to `out` every ring whose current tail appears to hold a committed record. This
    /// is only a hint: `peek`, `front`, and `view` perform the Acquire load required before
    /// consuming a record.
    pub fn poll(&self, out: &mut Vec<usize>) {
        // SAFETY: `active_cpus` points into `ShmHeader` inside `self.map.meta`.
        let words = unsafe { &*self.active_cpus };
        for (w, word) in words[..self.active_words].iter().enumerate() {
            let mut bits = word.load(Acquire);
            let base_ring = w << 6;
            while bits != 0 {
                let ring = base_ring + bits.trailing_zeros() as usize;
                bits &= bits - 1;
                if ring < self.slots.len() {
                    let slot = &self.slots[ring];
                    let tail = slot.tail;
                    if slot.tag(tail).load(Relaxed) == tag_for(tail) {
                        out.push(ring);
                    }
                }
            }
        }
        for ring in ACTIVE_CPUS_CAPACITY..self.slots.len() {
            let slot = &self.slots[ring];
            let tail = slot.tail;
            if slot.tag(tail).load(Relaxed) == tag_for(tail) {
                out.push(ring);
            }
        }
    }

    /// The committed records of `ring` from its read position, front first. Each step
    /// acquire-loads the next tag; the iterator ends at the first uncommitted position. Nothing is
    /// consumed.
    pub fn committed(&self, ring: usize) -> Committed<'_> {
        Committed {
            ring: &self.map.rings[ring],
            pos: self.slots[ring].tail,
            max_record: self.max_record,
        }
    }

    /// Acquire-loads the tag at `ring`'s tail and returns a copy of the committed record's
    /// header. Nothing is consumed.
    ///
    /// A successful `peek` authorizes subsequent [`payload_at`](Self::payload_at) and
    /// [`advance_len`](Self::advance_len) calls for the same `ring` and `header.len`.
    #[inline]
    pub fn peek(&self, ring: usize) -> Option<Header> {
        let slot = &self.slots[ring];
        let header = slot.header(slot.tail, self.max_record)?;
        slot.peeked_len.set(header.len);
        Some(header)
    }

    /// Acquire-loads the tag at `ring`'s tail and returns a copy of the committed record's
    /// header. Nothing is consumed.
    pub fn front(&self, ring: usize) -> Option<Header> {
        self.peek(ring)
    }

    /// Returns the payload of the front record previously acquired by [`peek`](Self::peek)
    /// without re-reading its tag or header.
    ///
    /// # Panics
    /// Panics if [`peek`](Self::peek) has not acquired a record of length `len` at `ring`'s
    /// current tail.
    #[inline]
    pub fn payload_at(&self, ring: usize, len: usize) -> &[u8] {
        let slot = &self.slots[ring];
        let peeked = slot.peeked_len.get();
        assert!(
            peeked != usize::MAX && peeked == len,
            "ring {ring}: payload_at called without matching peek"
        );
        // SAFETY: `peek` acquired the committed tag and validated `len <= self.max_record`,
        // the ring is double-mapped, and borrowing `&self` prevents advancing or publishing
        // this ring's tail.
        unsafe {
            slice::from_raw_parts(
                slot.at(slot.tail).add(ceph_rseq::HEADER_LEN as usize),
                len,
            )
        }
    }

    /// The front record's view: Acquire-loads the tag at the tail and panics if nothing is
    /// committed there. Nothing is consumed.
    pub fn view(&self, ring: usize) -> Record<'_> {
        let slot = &self.slots[ring];
        let tail = slot.tail;
        let header = slot
            .header(tail, self.max_record)
            .unwrap_or_else(|| panic!("ring {ring}: no record at {tail}"));
        Record {
            stream: header.stream,
            seq: header.seq,
            // SAFETY: the length was validated, the ring is double-mapped, and no tail moves
            // while the returned record borrows the reader.
            payload: unsafe {
                slice::from_raw_parts(
                    slot.at(tail).add(ceph_rseq::HEADER_LEN as usize),
                    header.len,
                )
            },
        }
    }

    /// Consumes the front record previously acquired by [`peek`](Self::peek) without re-reading
    /// shared memory, advancing the local tail by `record_total(len)` and marking the ring for
    /// `publish`.
    ///
    /// # Panics
    /// Panics if [`peek`](Self::peek) has not acquired a record of length `len` at `ring`'s
    /// current tail.
    #[inline]
    pub fn advance_len(&mut self, ring: usize, len: usize) {
        let slot = &mut self.slots[ring];
        let peeked = *slot.peeked_len.get_mut();
        assert!(
            peeked != usize::MAX && peeked == len,
            "ring {ring}: advance_len called without matching peek"
        );
        *slot.peeked_len.get_mut() = usize::MAX;
        slot.tail += record_total(len as u64);
        self.mark_dirty(ring);
    }

    /// Consumes the front record: Acquire-loads the tag (panics if nothing is committed),
    /// advances the local tail by its total, and marks the ring for `publish`. Shared memory is
    /// not touched.
    pub fn advance(&mut self, ring: usize) {
        let slot = &mut self.slots[ring];
        let tail = slot.tail;
        let header = slot
            .header(tail, self.max_record)
            .unwrap_or_else(|| panic!("ring {ring}: no record at {tail}"));
        *slot.peeked_len.get_mut() = usize::MAX;
        slot.tail = tail + record_total(header.len as u64);
        self.mark_dirty(ring);
    }

    /// Release-stores every local tail that moved since the previous publish.
    pub fn publish(&mut self) {
        if !self.any_dirty {
            return;
        }
        self.any_dirty = false;
        for (w, word) in self.dirty_mask.iter_mut().enumerate() {
            let mut bits = *word;
            if bits == 0 {
                continue;
            }
            *word = 0;
            let base_ring = w << 6;
            while bits != 0 {
                let ring = base_ring + bits.trailing_zeros() as usize;
                bits &= bits - 1;
                self.map.rings[ring]
                    .shared_tail()
                    .store(self.slots[ring].tail, Release);
            }
        }
    }

    /// Tests only. Writes one record directly into `ring`, bypassing rseq and the lock.
    ///
    /// # Safety
    ///
    /// No `Writer` may push into `ring` while this runs, and no two calls may run on the same
    /// ring at once: the ring's private head and the record bytes are written without any
    /// synchronization against other writers.
    #[cfg(feature = "test-util")]
    pub unsafe fn write_unchecked(
        &self,
        ring: usize,
        stream: u64,
        seq: u64,
        payload: &[u8],
    ) -> Result<(), PushError> {
        write_record(
            &self.map.rings[ring],
            self.max_record,
            stream,
            seq,
            &[],
            payload,
        )?;
        let word = ring >> 6;
        if word < ACTIVE_WORDS {
            // SAFETY: `active_cpus` points into `ShmHeader` inside `self.map.meta`.
            let active = unsafe { &(*self.active_cpus)[word] };
            active.fetch_or(1_u64 << (ring & 63), Release);
        }
        Ok(())
    }
}

/// A producer's handle on the shared file. `Send` and `Sync`: one `Writer` can serve several
/// threads, and each push goes to the ring of the CPU the calling thread is on.
///
/// The library does not number records. Each stream's records must be committed in sequence
/// order, which one pushing thread per stream guarantees; the sequence number advances only
/// after a successful push; and sequence numbers stay below 2^63, because the top bit marks
/// the end record.
///
/// On Linux a push runs as a restartable sequence: if the thread is preempted or moved to
/// another CPU mid-push, the push starts again on the new CPU's ring. On macOS every push
/// takes a spinlock on a single ring and the first push prints a warning; that mode is for
/// development.
///
/// ```no_run
/// use ceph_ring::{PushError, Writer};
///
/// # fn main() -> std::io::Result<()> {
/// # let (path, stream) = (String::new(), 0u64);
/// // `path` and `stream` come from the consumer, for example through `ceph_control::connect`.
/// let writer = Writer::attach(&path)?;
/// loop {
///     match writer.try_push(b"hello", stream, 0) {
///         Ok(()) => break,
///         Err(PushError::Full) => std::hint::spin_loop(),
///         Err(PushError::TooLarge) => panic!("payload too large"),
///     }
/// }
/// # Ok(())
/// # }
/// ```
pub struct Writer {
    #[allow(dead_code)] // keeps the mappings referenced by `table` alive
    map: Map,
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    table: Vec<RingArgs>,
    #[cfg(target_os = "linux")]
    rseq_offset: isize,
    max_record: usize,
    seen_cpus: [AtomicU64; ACTIVE_WORDS],
}

// SAFETY: the mappings are process-wide. `try_push` writes a ring only inside `push_record` on the
// calling thread's current CPU (off Linux, only under the header spinlock), and the tails,
// private lines, and `seen_cpus` are atomics.
unsafe impl Send for Writer {}
unsafe impl Sync for Writer {}

impl Writer {
    /// Maps the shared file at `path`, from [`Reader::name`].
    ///
    /// Fails with `InvalidData` when the file has no ring layout, an invalid one, or one made
    /// for a different number of CPUs. On Linux, fails with `Unsupported` when glibc has not
    /// registered restartable sequences for the process; a push from a thread that has no
    /// registration panics.
    pub fn attach(path: &str) -> io::Result<Writer> {
        #[cfg(target_os = "linux")]
        let rseq_offset = ceph_rseq::rseq_offset().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "glibc did not register rseq",
            )
        })?;
        #[cfg(target_os = "linux")]
        let backing = Backing::open_file(Path::new(path))?;
        #[cfg(target_os = "macos")]
        let backing = Backing::open_shm(path)?;
        let page = backing.page_size()?;
        let len = backing.len()?;
        if len < page {
            return Err(invalid_geometry());
        }
        let (nr_rings, ring_size, max_record) = {
            let mapping = Mapping::read_only(backing.fd(), 0, page)?;
            let header = mapping.as_ptr().cast::<ShmHeader>();
            // SAFETY: the header is in the temporary mapping.
            let magic = unsafe { (*header).magic.load(Acquire) };
            if magic != MAGIC {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "shm object has no ring magic",
                ));
            }
            // SAFETY: seeing `magic` with Acquire synchronizes with `create` publishing the layout.
            unsafe {
                (
                    usize::try_from((*header).nr_rings).map_err(|_| invalid_geometry())?,
                    usize::try_from((*header).ring_size).map_err(|_| invalid_geometry())?,
                    usize::try_from((*header).max_record).map_err(|_| invalid_geometry())?,
                )
            }
        };
        if nr_rings != expected_rings()?
            || !ring_size.is_power_of_two()
            || ring_size % page != 0
            || ring_size > isize::MAX as usize / 2
            || ring_size.checked_sub(ceph_rseq::HEADER_LEN as usize + 8)
                .is_none_or(|capacity| max_record > capacity)
            || backing_len(nr_rings, ring_size, page)? > len
        {
            return Err(invalid_geometry());
        }
        let map = Map::new(backing.fd(), nr_rings, ring_size, page)?;
        let table = map.rings.iter().map(Ring::args).collect();
        Ok(Writer {
            map,
            table,
            #[cfg(target_os = "linux")]
            rseq_offset,
            max_record,
            seen_cpus: std::array::from_fn(|_| AtomicU64::new(0)),
        })
    }

    #[inline]
    fn mark_active(&self, cpu: usize) {
        let word = cpu >> 6;
        if word < ACTIVE_WORDS {
            let bit = 1_u64 << (cpu & 63);
            if self.seen_cpus[word].load(Acquire) & bit == 0 {
                self.mark_active_cold(word, bit);
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn mark_active_cold(&self, word: usize, bit: u64) {
        // Publish into shared memory before updating `seen_cpus` so another thread sharing this
        // `Writer` cannot observe the local bit set before the reader can observe `active_cpus`.
        // SAFETY: `ShmHeader` sits at offset 0 of the live metadata mapping owned by `self.map`.
        let active = unsafe { &(*self.map.meta.as_ptr().cast::<ShmHeader>()).active_cpus.0[word] };
        active.fetch_or(bit, Release);
        self.seen_cpus[word].fetch_or(bit, Release);
    }

    /// Commits `payload` as one record of `stream` with sequence number `seq`, into the ring
    /// of the current CPU.
    pub fn try_push(&self, payload: &[u8], stream: u64, seq: u64) -> Result<(), PushError> {
        self.try_push_with_header(&[], payload, stream, seq)
    }

    /// Pushes `header` followed by `payload` as one record, so a caller can prefix its own
    /// fields without first copying the payload. `max_record` limits the two together.
    ///
    /// # Panics
    ///
    /// Panics if the header exceeds 32 bytes or is not a multiple of 8 bytes.
    pub fn try_push_with_header(
        &self,
        header: &[u8],
        payload: &[u8],
        stream: u64,
        seq: u64,
    ) -> Result<(), PushError> {
        assert!(header.len() <= 32 && header.len().is_multiple_of(8));
        if header.len() > self.max_record || payload.len() > self.max_record - header.len() {
            return Err(PushError::TooLarge);
        }
        self.push(header, payload, stream, seq)
    }

    /// Pushes the stream's end record: an empty payload with sequence number `seq` (one past
    /// the last record) and [`END_OF_STREAM`] set. It only places the record in a ring.
    pub fn try_finish(&self, stream: u64, seq: u64) -> Result<(), PushError> {
        self.try_push(&[], stream, seq | END_OF_STREAM)
    }

    #[cfg(target_os = "linux")]
    fn push(&self, header: &[u8], payload: &[u8], stream: u64, seq: u64) -> Result<(), PushError> {
        // SAFETY: `self.rseq_offset` was obtained from `ceph_rseq::rseq_offset()` in `attach`.
        let area = unsafe { ThreadArea::from_offset(self.rseq_offset) };
        #[cfg(target_arch = "aarch64")]
        let mut small = [0_u8; 16];
        #[cfg(target_arch = "aarch64")]
        let src = if (1..16).contains(&payload.len()) {
            small[..payload.len()].copy_from_slice(payload);
            small.as_ptr()
        } else {
            payload.as_ptr()
        };
        #[cfg(not(target_arch = "aarch64"))]
        let src = payload.as_ptr();
        let mut record = RecordArgs {
            len: (header.len() + payload.len()) as u64,
            stream,
            seq,
            src,
            header_len: header.len() as u64,
            header: [0; 4],
        };
        for (word, bytes) in record.header.iter_mut().zip(header.as_chunks::<8>().0) {
            *word = u64::from_ne_bytes(*bytes);
        }
        loop {
            // SAFETY: `table` has one live entry per possible CPU, the source has the required
            // readable span, and create's size check reserves the record and following tag word.
            match unsafe { push_record(area, self.table.as_ptr(), &record) } {
                Push::Committed(cpu) => {
                    self.mark_active(cpu as usize);
                    return Ok(());
                }
                Push::Full => return Err(PushError::Full),
                Push::Aborted => {
                    if area.cpu_id() < 0 {
                        panic!("rseq is not registered for this thread");
                    }
                }
            }
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn push(&self, header: &[u8], payload: &[u8], stream: u64, seq: u64) -> Result<(), PushError> {
        use std::sync::atomic::Ordering::Relaxed;

        static WARN: std::sync::Once = std::sync::Once::new();
        WARN.call_once(|| {
            eprintln!(
                "WARNING: ceph-ring: rseq is unavailable on this OS, so every push takes a \
                 spinlock on a single ring. Development only, NOT for production."
            )
        });
        // SAFETY: `ShmHeader` starts at the beginning of the metadata mapping.
        let lock = unsafe { &(*self.map.meta.as_ptr().cast::<ShmHeader>()).lock };
        while lock.compare_exchange(0, 1, Acquire, Relaxed).is_err() {
            std::hint::spin_loop();
        }
        let result = write_record(
            &self.map.rings[0],
            self.max_record,
            stream,
            seq,
            header,
            payload,
        );
        lock.store(0, Release);
        if result.is_ok() {
            self.mark_active(0);
        }
        result
    }
}

#[cfg(any(not(target_os = "linux"), feature = "test-util"))]
fn write_record(
    ring: &Ring,
    max_record: usize,
    stream: u64,
    seq: u64,
    header: &[u8],
    payload: &[u8],
) -> Result<(), PushError> {
    if header.len() > max_record || payload.len() > max_record - header.len() {
        return Err(PushError::TooLarge);
    }
    let len = header.len() + payload.len();
    let ring_size = ring.mapping.len() as u64;
    let private = ring.private();
    let mut at = private.head.load(Relaxed);
    if let Some(header) = ring.header(at, max_record) {
        at += record_total(header.len as u64);
    }
    let total = record_total(len as u64);
    if at + total + 8 > ring.shared_tail().load(Acquire) + ring_size {
        return Err(PushError::Full);
    }
    private.head.store(at, Relaxed);
    // SAFETY: create's size check keeps this record and the following tag word inside the double
    // mapping. The consumer has released the space, and the caller excludes concurrent writers.
    unsafe {
        let start = ring.at(at);
        (&*start.add(total as usize).cast::<AtomicU64>()).store(0, Relaxed);
        start.add(LEN_OFFSET).cast::<u64>().write(len as u64);
        start.add(STREAM_OFFSET).cast::<u64>().write(stream);
        start.add(SEQ_OFFSET).cast::<u64>().write(seq);
        ptr::copy_nonoverlapping(
            header.as_ptr(),
            start.add(ceph_rseq::HEADER_LEN as usize),
            header.len(),
        );
        ptr::copy_nonoverlapping(
            payload.as_ptr(),
            start.add(ceph_rseq::HEADER_LEN as usize + header.len()),
            payload.len(),
        );
        (&*start.add(TAG_OFFSET).cast::<AtomicU64>()).store(tag_for(at), Release);
    }
    Ok(())
}

fn invalid_geometry() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid shared-memory ring geometry")
}

fn backing_len(nr_rings: usize, ring_size: usize, page: usize) -> io::Result<usize> {
    let rings = nr_rings.checked_mul(ring_size).ok_or_else(invalid_geometry)?;
    meta_bytes(nr_rings, page)?.checked_add(rings).ok_or_else(invalid_geometry)
}

fn meta_bytes(nr_rings: usize, page: usize) -> io::Result<usize> {
    let private = nr_rings.checked_mul(size_of::<Private>()).ok_or_else(invalid_geometry)?;
    private_offset(nr_rings)?
        .checked_add(private)
        .and_then(|len| len.checked_next_multiple_of(page))
        .ok_or_else(invalid_geometry)
}

fn private_offset(nr_rings: usize) -> io::Result<usize> {
    nr_rings
        .checked_mul(size_of::<SharedTail>())
        .and_then(|len| len.checked_add(TAILS_OFFSET))
        .and_then(|len| len.checked_next_multiple_of(align_of::<Private>()))
        .ok_or_else(invalid_geometry)
}

fn expected_rings() -> io::Result<usize> {
    #[cfg(target_os = "linux")]
    { possible_cpus() }
    #[cfg(all(not(target_os = "linux"), not(feature = "test-util")))]
    { Ok(1) }
    #[cfg(all(not(target_os = "linux"), feature = "test-util"))]
    { Ok(2) }
}

/// Max id in the possible-CPU list, plus one.
#[cfg(target_os = "linux")]
fn possible_cpus() -> io::Result<usize> {
    let list = std::fs::read_to_string("/sys/devices/system/cpu/possible")?;
    let mut max = 0;
    for id in list.trim().split([',', '-']) {
        max = max.max(id.parse::<usize>().map_err(io::Error::other)?);
    }
    max.checked_add(1).ok_or_else(invalid_geometry)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reader(max_record: usize) -> Reader {
        Reader::create(Config {
            ring_size: 64 * 1024,
            max_record,
            dir: "/dev/shm".into(),
        }).unwrap()
    }

    #[test]
    fn attach_rejects_corrupt_geometry() {
        let reader = reader(100);
        let page = reader.backing.page_size().unwrap() as u64;
        let rings = reader.nr_rings() as u64;
        let size = 64 * 1024;
        let cases = [
            ("zero rings", 0, size, 100),
            ("wrong CPU count", rings + 1, size, 100),
            ("zero size", rings, 0, 100),
            ("non-power-of-two size", rings, 3 * page, 100),
            ("unaligned size", rings, page / 2, 100),
            ("unrepresentable aliases", rings, 1 << 63, 100),
            ("overflowing extent", rings, 1 << 61, 100),
            ("record exceeds capacity", rings, size, size - ceph_rseq::HEADER_LEN - 7),
        ];
        for (case, nr_rings, ring_size, max_record) in cases {
            let header = reader.map.meta.as_ptr().cast::<ShmHeader>();
            // SAFETY: this test exclusively owns the quiescent backing and does not read records.
            unsafe {
                (*header).nr_rings = nr_rings;
                (*header).ring_size = ring_size;
                (*header).max_record = max_record;
            }
            let error = match Writer::attach(reader.name()) {
                Ok(_) => panic!("accepted {case}"),
                Err(error) => error,
            };
            assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{case}: {error}");
        }
    }

    #[test]
    fn attach_rejects_truncated_backing() {
        let reader = reader(100);
        let page = reader.backing.page_size().unwrap();
        for length in [0, reader.map.meta.len(), reader.backing.len().unwrap() - page] {
            let name = unique_name("cphbad").unwrap();
            #[cfg(target_os = "linux")]
            let backing = Backing::create_file(&Path::new("/dev/shm").join(name)).unwrap();
            #[cfg(target_os = "macos")]
            let backing = Backing::create_shm(&name).unwrap();
            if length != 0 {
                backing.resize(length).unwrap();
            }
            assert_eq!(backing.len().unwrap(), length);
            if length >= page {
                let mapping = Mapping::new(backing.fd(), 0, page).unwrap();
                let header = mapping.as_ptr().cast::<ShmHeader>();
                // SAFETY: this test exclusively owns this new, writable header mapping.
                unsafe {
                    header.write(ShmHeader {
                        magic: AtomicU64::new(0),
                        nr_rings: reader.nr_rings() as u64,
                        ring_size: 64 * 1024,
                        max_record: 100,
                        lock: AtomicU32::new(0),
                        active_cpus: ActiveCpus(std::array::from_fn(|_| AtomicU64::new(0))),
                    });
                    (*header).magic.store(MAGIC, Release);
                }
            }
            assert!(Writer::attach(backing.name()).is_err(), "accepted {length}-byte backing");
        }
    }

    #[test]
    fn attach_round_trips_empty_and_maximum_records() {
        for max_record in [0, 64 * 1024 - ceph_rseq::HEADER_LEN as usize - 8] {
            let mut reader = reader(max_record);
            let writer = Writer::attach(reader.name()).unwrap();
            let payload = vec![0x5a; max_record];
            writer.try_push(&payload, 7, 11).unwrap();
            let mut ready = Vec::new();
            reader.poll(&mut ready);
            assert_eq!(ready.len(), 1);
            let record = reader.view(ready[0]);
            assert_eq!((record.stream, record.seq), (7, 11));
            assert_eq!(record.payload, payload);
            reader.advance(ready[0]);
            reader.publish();
        }
    }

    #[test]
    fn shared_tails_are_128_byte_aligned_and_spaced() {
        let reader = reader(64);
        for i in 0..reader.nr_rings() {
            let addr = reader.map.rings[i].shared_tail.as_ptr() as usize;
            assert_eq!(addr % 128, 0, "ring {i} shared_tail not 128B-aligned");
            if i > 0 {
                let prev = reader.map.rings[i - 1].shared_tail.as_ptr() as usize;
                assert_eq!(addr - prev, 128, "ring {i} shared_tail spacing != 128");
            }
        }
    }

    #[test]
    fn peek_payload_at_and_advance_len_round_trip() {
        let mut reader = reader(256);
        let writer = Writer::attach(reader.name()).unwrap();
        let payloads: &[&[u8]] = &[b"", b"a", b"short-15-bytes!", b"exactly-16-bytes", &[0x7c; 100]];
        for (seq, payload) in payloads.iter().enumerate() {
            writer.try_push(payload, 42, seq as u64).unwrap();
        }
        let mut ready = Vec::new();
        reader.poll(&mut ready);
        assert!(!ready.is_empty());

        let mut got = Vec::new();
        for &ring in &ready {
            while let Some(header) = reader.peek(ring) {
                assert_eq!(header.stream, 42);
                let bytes = reader.payload_at(ring, header.len).to_vec();
                // Calling payload_at twice before advancing must succeed.
                assert_eq!(reader.payload_at(ring, header.len), bytes.as_slice());
                got.push((header.seq, bytes));
                reader.advance_len(ring, header.len);
            }
        }
        assert!(reader.any_dirty);
        reader.publish();
        assert!(!reader.any_dirty);
        // Idle publish is a no-op.
        reader.publish();

        got.sort_by_key(|(seq, _)| *seq);
        assert_eq!(got.len(), payloads.len());
        for (seq, (got_seq, got_bytes)) in got.into_iter().enumerate() {
            assert_eq!(got_seq, seq as u64);
            assert_eq!(got_bytes, payloads[seq]);
        }
    }

    #[test]
    #[should_panic(expected = "payload_at called without matching peek")]
    fn payload_at_without_peek_panics() {
        let reader = reader(64);
        let _ = reader.payload_at(0, 0);
    }

    #[test]
    #[should_panic(expected = "advance_len called without matching peek")]
    fn advance_len_without_peek_panics() {
        let mut reader = reader(64);
        reader.advance_len(0, 0);
    }

    #[test]
    #[should_panic(expected = "payload_at called without matching peek")]
    fn payload_at_usize_max_without_peek_panics() {
        let reader = reader(64);
        let _ = reader.payload_at(0, usize::MAX);
    }

    #[test]
    #[should_panic(expected = "advance_len called without matching peek")]
    fn advance_len_usize_max_without_peek_panics() {
        let mut reader = reader(64);
        reader.advance_len(0, usize::MAX);
    }

    #[test]
    #[should_panic(expected = "payload_at called without matching peek")]
    fn payload_at_usize_max_after_advance_len_panics() {
        let mut reader = reader(64);
        let writer = Writer::attach(reader.name()).unwrap();
        writer.try_push(b"hello", 1, 0).unwrap();
        let mut ready = Vec::new();
        reader.poll(&mut ready);
        let ring = ready[0];
        let header = reader.peek(ring).unwrap();
        reader.advance_len(ring, header.len);
        let _ = reader.payload_at(ring, usize::MAX);
    }

    #[test]
    #[should_panic(expected = "advance_len called without matching peek")]
    fn advance_len_usize_max_after_advance_len_panics() {
        let mut reader = reader(64);
        let writer = Writer::attach(reader.name()).unwrap();
        writer.try_push(b"hello", 1, 0).unwrap();
        let mut ready = Vec::new();
        reader.poll(&mut ready);
        let ring = ready[0];
        let header = reader.peek(ring).unwrap();
        reader.advance_len(ring, header.len);
        reader.advance_len(ring, usize::MAX);
    }
}
