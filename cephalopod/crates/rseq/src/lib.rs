//! Record layout and the rseq critical section that writes a per-CPU ring.
//!
//! Internal to `ceph-ring`; use `ceph_ring::Writer` instead. A record is a [`HEADER_LEN`]-byte header followed by its payload, and a tag word written last by a single release store commits it. On Linux, [`push_record`] runs as a restartable sequence (rseq): if the kernel preempts the thread or moves it to another CPU mid-push, the call returns [`Push::Aborted`] and the caller retries on the new CPU's ring. Linux builds require glibc on x86_64 or aarch64.
//!
//! # For implementers
//!
//! Absolute ring positions and their additions must never wrap.

#[cfg(all(target_os = "linux", not(target_env = "gnu")))]
compile_error!("ceph-rseq requires the GNU libc environment");
#[cfg(all(
    target_os = "linux",
    not(any(target_arch = "x86_64", target_arch = "aarch64"))
))]
compile_error!("ceph-rseq requires x86_64 or aarch64");

#[cfg(target_os = "linux")]
use std::arch::asm;
#[cfg(target_os = "linux")]
use std::ptr;
use std::sync::atomic::AtomicU64;

/// Record header, 32 bytes, 8-aligned, followed by the payload padded to 8.
pub const HEADER_LEN: u64 = 32;
pub const TAG_OFFSET: usize = 0;
pub const LEN_OFFSET: usize = 8;
pub const STREAM_OFFSET: usize = 16;
pub const SEQ_OFFSET: usize = 24;

/// Bytes a record with `len` payload bytes occupies: the header plus the payload padded to
/// eight bytes.
pub const fn record_total(len: u64) -> u64 {
    HEADER_LEN + len.next_multiple_of(8)
}

/// The tag a committed record at `pos` carries.
pub const fn tag_for(pos: u64) -> u64 {
    pos | 1
}

/// One CPU's private cached head and consumer tail.
///
/// `head` is written by `Reader::create` once, then only inside [`push_record`] on this CPU.
/// `tail` is read and refreshed from the shared consumer tail inside [`push_record`].
#[repr(C, align(128))]
pub struct Private {
    pub head: AtomicU64,
    pub tail: AtomicU64,
}

/// One ring, as the critical section sees it. The writer keeps one per possible CPU in a
/// contiguous table indexed by CPU number.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct RingArgs {
    pub base: *mut u8,
    pub private: *const Private,
    pub mask: u64,
    pub shared_tail: *const AtomicU64,
}

const _: () = assert!(size_of::<RingArgs>() == 32);

/// One record to push. The first 24 bytes are header bytes 8..32 in ring layout.
#[repr(C)]
pub struct RecordArgs {
    pub len: u64,
    pub stream: u64,
    pub seq: u64,
    pub src: *const u8,
    pub header_len: u64,
    pub header: [u64; 4],
}

#[cfg(target_os = "linux")]
unsafe extern "C" {
    static __rseq_offset: isize;
    static __rseq_size: u32;
}

/// Returns whether glibc registered an rseq area for this process's threads.
#[cfg(target_os = "linux")]
pub fn registered() -> bool {
    // SAFETY: glibc exports this process-wide value for the life of the process.
    unsafe { ptr::read_volatile(ptr::addr_of!(__rseq_size)) != 0 }
}

/// Returns glibc's process-wide offset from the thread pointer to `struct rseq`,
/// or `None` when glibc did not register rseq for this process.
#[cfg(target_os = "linux")]
pub fn rseq_offset() -> Option<isize> {
    if !registered() {
        return None;
    }
    // SAFETY: glibc initializes `__rseq_offset` before `main` and never changes it.
    Some(unsafe { ptr::read_volatile(ptr::addr_of!(__rseq_offset)) })
}

/// The calling thread's `struct rseq`. This value is neither `Send` nor `Sync`.
#[cfg(target_os = "linux")]
#[derive(Clone, Copy)]
pub struct ThreadArea {
    ptr: *mut u8,
}

#[cfg(target_os = "linux")]
impl ThreadArea {
    /// Returns this thread's rseq area, or `None` when glibc did not register it.
    pub fn current() -> Option<ThreadArea> {
        let offset = rseq_offset()?;
        // SAFETY: `offset` came from `rseq_offset()` in this process.
        Some(unsafe { Self::from_offset(offset) })
    }

    /// Returns this thread's rseq area using a cached offset from [`rseq_offset`].
    ///
    /// # Safety
    ///
    /// `offset` must be the value returned by [`rseq_offset`] in this process.
    #[inline(always)]
    pub unsafe fn from_offset(offset: isize) -> ThreadArea {
        let thread_pointer: *mut u8;
        // SAFETY: this reads the architecture thread pointer without changing machine state.
        unsafe {
            #[cfg(target_arch = "x86_64")]
            asm!(
                "movq %fs:0, {thread_pointer}",
                thread_pointer = out(reg) thread_pointer,
                options(att_syntax, nostack, readonly),
            );
            #[cfg(target_arch = "aarch64")]
            asm!(
                "mrs {thread_pointer}, tpidr_el0",
                thread_pointer = out(reg) thread_pointer,
                options(nostack, readonly),
            );
        }

        ThreadArea {
            // SAFETY: glibc's offset identifies this thread's rseq area within its TLS allocation.
            ptr: unsafe { thread_pointer.offset(offset) },
        }
    }

    /// Returns a volatile read of `cpu_id`; a negative value means this thread is not registered.
    pub fn cpu_id(self) -> i32 {
        // SAFETY: `ThreadArea` can only be created for the calling thread's registered area.
        unsafe { ptr::read_volatile(self.ptr.add(4).cast::<i32>()) }
    }
}

/// Outcome of one [`push_record`] attempt.
#[cfg(target_os = "linux")]
#[derive(Debug, PartialEq, Eq)]
pub enum Push {
    /// The record is committed in the ring of the returned CPU id.
    Committed(u32),
    /// The record does not fit after refreshing the cached tail. No record bytes were written.
    Full,
    /// The attempt was cut short because registration failed, or the thread was preempted,
    /// migrated, or signalled before the tag store. The interruption point determines whether the
    /// private head is updated and which record bytes are written. Retry.
    Aborted,
}

/// Appends one record to the current CPU's ring inside one rseq critical section.
///
/// `rings` is a contiguous table indexed by CPU number. `record` supplies the three ring header
/// fields after the tag, small header words, and the payload source. `len` is header plus payload.
/// The section reads its CPU, selects the matching ring,
/// advances past at most one committed record at the cached head, and checks room against the
/// cached tail. Only when that check fails does it acquire the shared tail, cache it, and check
/// once more. It then writes the record, clears the following tag, and commits with the tag store
/// as the section's last instruction.
///
/// The cached-tail check relies on ordering: the in-section plain load of `private.tail` is
/// followed only by stores that depend on the room-check branch. Both supported architectures
/// order those stores after the load through this control dependency. The branch must remain
/// between that load and every store to the ring.
///
/// How the critical section works:
///
/// 1. The asm emits a `struct rseq_cs` descriptor into the `__rseq_cs` section. It holds the
///    start address of the section, its length, and the address of the abort handler.
/// 2. Storing the descriptor's address into `rseq->rseq_cs` arms it. While the thread's
///    instruction pointer is inside the section, any preemption, migration, or signal makes the
///    kernel resume the thread at the abort handler instead of where it was.
/// 3. That store is the last instruction before the start. If anything ran in between, a
///    preemption there would make the kernel clear `rseq_cs` (the instruction pointer is outside
///    the range) and the section would run unprotected.
/// 4. The section reads `rseq->cpu_id`, aborts if it is negative, and uses it to select a
///    [`RingArgs`]. It advances past one committed record at the cached head when present.
/// 5. It checks that the record and following tag word fit below the cached tail plus the ring
///    size. On failure it refreshes the cached tail from `shared_tail` with Acquire and checks once
///    more. It stores the record position to the private head.
/// 6. It writes the length, stream, sequence number, header words, and payload, clears the following
///    tag word, then stores the position tag.
///    The tag store is the commit and the last instruction of the section: before it the consumer
///    sees no record at this position, after it the consumer sees the whole record.
/// 7. The kernel only jumps to an abort handler preceded by the 4-byte signature glibc registered
///    (`RSEQ_SIG`).
///
/// Local labels, the same on both architectures:
///
/// | Label | Meaning |
/// |---|---|
/// | 20 | the `struct rseq_cs` descriptor (in `__rseq_cs`) |
/// | 30 | start of the critical section |
/// | 40 | end of the critical section, right after the tag store |
/// | 50 | cached-head committed-record check |
/// | 51 | cached-head walk exit |
/// | 52 | payload-copy join and commit |
/// | 53 | 32-byte SIMD copy loop |
/// | 54 | optional 16-byte remainder |
/// | 55 | trailing overlapping 16-byte copy |
/// | 56 | payload copy path split (x86_64 `< 16` scalar tail; aarch64 `>= 16` setup) |
/// | 57 | header-word copy loop |
/// | 58 | header copy done |
/// | 59 | room is available |
/// | 60 | abort handler: result `-2`, `Aborted` |
/// | 70 | ring full: result `-1`, `Full` |
/// | 80..82 | x86_64 scalar tail (4, 2, 1 byte chunks) |
/// | 90 | common exit; success leaves non-negative committed `cpu_id` |
///
/// # Safety
///
/// `rings` must point to a live [`RingArgs`] for every CPU number the calling thread can observe.
/// Each `private` must be live and aligned; its head must be a multiple of 8 and only be written by
/// this function while running on that CPU. Each `base` must be 8-aligned and double-map a ring
/// whose nonzero power-of-two size is `mask + 1`. The destination record and following tag word
/// must be writable and must not overlap either argument struct or private metadata. Each
/// `shared_tail` must point to the live consumer tail for that ring. Positions and their additions
/// must not wrap. `record` must be live and must not overlap a destination. `header_len` must be a
/// multiple of 8, at most 32, and no greater than `len`; its first `header_len` bytes are copied from
/// `header` before the payload. Its `src` must not overlap a destination or private metadata and
/// must be readable for `len - header_len` bytes (and on `aarch64`, for 16 bytes when
/// `0 < len - header_len < 16`). The combined length and its padded record size must not overflow.
#[cfg(target_os = "linux")]
#[inline(never)]
pub unsafe fn push_record(
    area: ThreadArea,
    rings: *const RingArgs,
    record: *const RecordArgs,
) -> Push {
    let result: u64;

    // SAFETY: the caller provides the memory and per-CPU writer guarantees documented above.
    unsafe {
        // x86_64. Uses only System V caller-saved registers (rdi, rsi, rdx, rcx, rax, r8-r11,
        // xmm0-xmm2) so the function spills zero callee-saved registers.
        //   Input ABI:  rdi = area.ptr, rsi = rings, rdx = record
        //   After ring load: r9 = base, rax = private, r10 = mask, r8 = shared_tail, xmm2 = cpu_id
        //   During copy: r8 = tag_ptr, rcx = next_tag_ptr, r11 = cur, rdi = dst, r10 = src,
        //                rsi = payload_len, rax/rdx/r9/xmm0/xmm1 = scratch
        //   Output ABI: rax = cpu_id (>= 0) on commit, -1 on Full, -2 on Aborted
        #[cfg(target_arch = "x86_64")]
        asm!(
            // Emit descriptor = { version 0, flags 0, start, length, abort handler }.
            ".pushsection __rseq_cs, \"aw\"",
            ".balign 32",
            "20:",
            ".long 0, 0",
            ".quad 30f, 40f - 30f, 60f",
            ".popsection",
            // Arm rseq->rseq_cs immediately before the start label.
            "leaq 20b(%rip), %rax",
            "movq %rax, 8(%rdi)",
            "30:",
            // Select this CPU's 32-byte RingArgs. A negative cpu_id means registration failed.
            "movslq 4(%rdi), %r8",
            "movd %r8d, %xmm2",
            "shlq $5, %r8",
            "js 60f",
            "addq %rsi, %r8",
            "movq (%r8), %r9",
            "movq 8(%r8), %rax",
            "movq 16(%r8), %r10",
            "movq 24(%r8), %r8",
            // Start at the cached head.
            "movq (%rax), %r11",
            // A commit leaves head at that record's start, while an abort leaves it at an
            // uncommitted start, so at most one committed record is past the cached head.
            "50:",
            "movq %r11, %rdi",
            "andq %r10, %rdi",
            "addq %r9, %rdi",
            "leaq 1(%r11), %rcx",
            "cmpq %rcx, (%rdi)",
            "jne 51f",
            "movq 8(%rdi), %rcx",
            "leaq 39(%r11,%rcx), %r11",
            "andq $-8, %r11",
            "51:",
            // Full unless the record and next tag word fit under the cached tail. Refresh the
            // tail with Acquire only after that check fails, then check once more.
            "movq (%rdx), %rsi",
            "leaq 47(%r11,%rsi), %rcx",
            "andq $-8, %rcx",
            "movq 8(%rax), %rdi",
            "leaq 1(%rdi,%r10), %rdi",
            "cmpq %rdi, %rcx",
            "jbe 59f",
            "movq (%r8), %rdi",
            "movq %rdi, 8(%rax)",
            "leaq 1(%rdi,%r10), %rdi",
            "cmpq %rdi, %rcx",
            "ja 70f",
            "59:",
            // Cache this record's base before writing it.
            "movq %r11, (%rax)",
            // Compute record start (tag_ptr in r8) and next record's tag pointer (in rcx),
            // releasing base (r9) and mask (r10) for the header and payload copy.
            "movq %r11, %rdi",
            "andq %r10, %rdi",
            "addq %r9, %rdi",
            "movq %rdi, %r8",
            "leaq -8(%rcx), %rcx",
            "andq %r10, %rcx",
            "addq %r9, %rcx",
            // Copy ring header bytes 8..32 from RecordArgs.
            "movdqu (%rdx), %xmm0",
            "movdqu %xmm0, 8(%rdi)",
            "movq 16(%rdx), %rax",
            "movq %rax, 24(%rdi)",
            "addq $32, %rdi",
            // Copy only the supplied header words, with 8-byte stores.
            "movq 32(%rdx), %r9",
            "subq %r9, %rsi",
            "movq 24(%rdx), %r10",
            "testq %r9, %r9",
            "jz 58f",
            "leaq 40(%rdx), %rdx",
            "57:",
            "movq (%rdx), %rax",
            "movq %rax, (%rdi)",
            "addq $8, %rdx",
            "addq $8, %rdi",
            "subq $8, %r9",
            "jnz 57b",
            "58:",
            // Copy payload with SSE2 movdqu (>= 16 B) or exact scalar tail (1..15 B).
            // All stores are interruptible and TSO-ordered before the final tag store.
            "testq %rsi, %rsi",
            "jz 52f",
            "cmpq $16, %rsi",
            "jb 56f",
            "leaq (%r10,%rsi), %rax",
            "leaq (%rdi,%rsi), %rdx",
            "cmpq $32, %rsi",
            "jb 54f",
            "53:",
            "movdqu (%r10), %xmm0",
            "movdqu 16(%r10), %xmm1",
            "movdqu %xmm0, (%rdi)",
            "movdqu %xmm1, 16(%rdi)",
            "addq $32, %r10",
            "addq $32, %rdi",
            "subq $32, %rsi",
            "cmpq $32, %rsi",
            "jae 53b",
            "54:",
            "cmpq $16, %rsi",
            "jb 55f",
            "movdqu (%r10), %xmm0",
            "movdqu %xmm0, (%rdi)",
            "subq $16, %rsi",
            "55:",
            "testq %rsi, %rsi",
            "jz 52f",
            "movdqu -16(%rax), %xmm0",
            "movdqu %xmm0, -16(%rdx)",
            "jmp 52f",
            "56:",
            "testb $8, %sil",
            "jz 80f",
            "movq (%r10), %rax",
            "movq %rax, (%rdi)",
            "addq $8, %r10",
            "addq $8, %rdi",
            "80:",
            "testb $4, %sil",
            "jz 81f",
            "movl (%r10), %eax",
            "movl %eax, (%rdi)",
            "addq $4, %r10",
            "addq $4, %rdi",
            "81:",
            "testb $2, %sil",
            "jz 82f",
            "movzwl (%r10), %eax",
            "movw %ax, (%rdi)",
            "addq $2, %r10",
            "addq $2, %rdi",
            "82:",
            "testb $1, %sil",
            "jz 52f",
            "movzbl (%r10), %eax",
            "movb %al, (%rdi)",
            "52:",
            // Clear the next record's tag word after the payload copy.
            "movq $0, (%rcx)",
            // Commit with the position tag; last instruction of the section.
            "orq $1, %r11",
            "movq %r11, (%r8)",
            "40:",
            "movd %xmm2, %eax",
            "jmp 90f",
            // RSEQ_SIG 0x53053053 is the tail of a `ud1` instruction so
            // disassemblers stay in sync. The kernel reads the 4 bytes before label 60.
            ".byte 0x0f, 0xb9, 0x3d",
            ".long 0x53053053",
            "60:",
            "movq $-2, %rax",
            "jmp 90f",
            "70:",
            "movq $-1, %rax",
            "90:",
            inout("rdi") area.ptr => _,
            inout("rsi") rings => _,
            inout("rdx") record => _,
            lateout("rax") result,
            out("rcx") _,
            out("r8") _,
            out("r9") _,
            out("r10") _,
            out("r11") _,
            out("xmm0") _,
            out("xmm1") _,
            out("xmm2") _,
            options(att_syntax, nostack),
        );

        // aarch64. There is no `rep movsb`, so the copy uses overlapping loads:
        //   src, dst: source and destination cursors
        //   left: bytes left to copy
        //   src_end, dst_end: ends of the source and destination payloads
        //   qa, qb (NEON), ra, rb (general): values in flight
        #[cfg(target_arch = "aarch64")]
        asm!(
            // Emit descriptor = { version 0, flags 0, start, length, abort handler }.
            ".pushsection __rseq_cs, \"aw\"",
            ".balign 32",
            "20:",
            ".long 0, 0",
            ".quad 30f, 40f - 30f, 60f",
            ".popsection",
            // Arm rseq->rseq_cs immediately before the start label.
            // adrp + add reaches the descriptor wherever the linker places __rseq_cs.
            "adrp {desc}, 20b",
            "add {desc}, {desc}, :lo12:20b",
            "str {desc}, [{rseq}, #8]",
            "30:",
            // Select this CPU's 32-byte RingArgs. A negative cpu_id means registration failed.
            "ldr {cpu_now:w}, [{rseq}, #4]",
            "tbnz {cpu_now:w}, #31, 60f",
            "add {ring}, {rings}, {cpu_now}, lsl #5",
            "ldp {ring_base}, {private}, [{ring}]",
            "ldp {mask}, {shared_tail}, [{ring}, #16]",
            "ldp {left}, {stream}, [{record}]",
            "ldp {seq}, {src}, [{record}, #16]",
            // Start at the cached head.
            "ldr {cur}, [{private}]",
            // A commit leaves head at that record's start, while an abort leaves it at an
            // uncommitted start, so at most one committed record is past the cached head.
            "50:",
            "and {dst}, {cur}, {mask}",
            "add {dst}, {ring_base}, {dst}",
            "orr {ra}, {cur}, #1",
            "ldr {rb}, [{dst}]",
            "cmp {rb}, {ra}",
            "b.ne 51f",
            "ldr {calc}, [{dst}, #8]",
            "add {calc}, {calc}, #39",
            "and {calc}, {calc}, #-8",
            "add {cur}, {cur}, {calc}",
            "51:",
            // Full unless the record and next tag word fit under the cached tail. Refresh the
            // tail with Acquire only after that check fails, then check once more.
            "add {calc}, {left}, #39",
            "and {calc}, {calc}, #-8",
            "add {calc}, {cur}, {calc}",
            "add {calc}, {calc}, #8",
            "ldr {ra}, [{private}, #8]",
            "add {ra}, {ra}, {mask}",
            "add {ra}, {ra}, #1",
            "cmp {calc}, {ra}",
            "b.ls 59f",
            "ldar {ra}, [{shared_tail}]",
            "str {ra}, [{private}, #8]",
            "add {ra}, {ra}, {mask}",
            "add {ra}, {ra}, #1",
            "cmp {calc}, {ra}",
            "b.hi 70f",
            "59:",
            // Cache this record's base before writing it.
            "str {cur}, [{private}]",
            // Find the record and copy header bytes 8..32 from RecordArgs.
            "and {dst}, {cur}, {mask}",
            "add {dst}, {ring_base}, {dst}",
            "mov {tag_ptr}, {dst}",
            "stp {left}, {stream}, [{dst}, #8]",
            "str {seq}, [{dst}, #24]",
            "add {dst}, {dst}, #32",
            // Header words precede the payload; retain only the payload length in `left`.
            "ldr {ra}, [{record}, #32]",
            "sub {left}, {left}, {ra}",
            "add {seq}, {record}, #40",
            "cbz {ra}, 58f",
            "57:",
            "ldr {rb}, [{seq}], #8",
            "str {rb}, [{dst}], #8",
            "subs {ra}, {ra}, #8",
            "b.ne 57b",
            "58:",
            "cbz {left}, 52f",
            "cmp {left}, #16",
            "b.hs 56f",
            // Short payloads are staged in a readable 16-byte buffer. Extra stores land in the
            // reserved padding and following tag word, which is cleared below.
            "ldr {qa:q}, [{src}]",
            "str {qa:q}, [{dst}]",
            "b 52f",
            "56:",
            "add {src_end}, {src}, {left}",
            "add {dst_end}, {dst}, {left}",
            "cmp {left}, #32",
            "b.lo 54f",
            // Copy full 32-byte blocks.
            "53:",
            "ldp {qa:q}, {qb:q}, [{src}], #32",
            "stp {qa:q}, {qb:q}, [{dst}], #32",
            "sub {left}, {left}, #32",
            "cmp {left}, #32",
            "b.hs 53b",
            "54:",
            "cmp {left}, #16",
            "b.lo 55f",
            "ldr {qa:q}, [{src}], #16",
            "str {qa:q}, [{dst}], #16",
            "sub {left}, {left}, #16",
            "55:",
            "cbz {left}, 52f",
            "ldr {qa:q}, [{src_end}, #-16]",
            "str {qa:q}, [{dst_end}, #-16]",
            "52:",
            // Clear the next record's tag word after the payload copy.
            "sub {calc}, {calc}, #8",
            "and {dst}, {calc}, {mask}",
            "add {dst}, {ring_base}, {dst}",
            "str xzr, [{dst}]",
            // Commit. Store-release of the tag orders it after the record stores.
            "orr {cur}, {cur}, #1",
            "stlr {cur}, [{tag_ptr}]",
            "40:",
            "mov {result:w}, {cpu_now:w}",
            "b 90f",
            // RSEQ_SIG is the `brk #0x45e0` instruction. The kernel reads the 4 bytes
            // before label 60.
            ".inst 0xd428bc00",
            "60:",
            "mov {result}, #-2",
            "b 90f",
            "70:",
            "mov {result}, #-1",
            "90:",
            rseq = in(reg) area.ptr,
            rings = in(reg) rings,
            record = in(reg) record,
            desc = out(reg) _,
            cpu_now = out(reg) _,
            ring = out(reg) _,
            private = out(reg) _,
            ring_base = out(reg) _,
            mask = out(reg) _,
            shared_tail = out(reg) _,
            stream = out(reg) _,
            seq = out(reg) _,
            src = out(reg) _,
            left = out(reg) _,
            cur = out(reg) _,
            calc = out(reg) _,
            dst = out(reg) _,
            tag_ptr = out(reg) _,
            src_end = out(reg) _,
            dst_end = out(reg) _,
            qa = out(vreg) _,
            qb = out(vreg) _,
            ra = out(reg) _,
            rb = out(reg) _,
            result = lateout(reg) result,
            options(nostack),
        );
    }

    match result as i64 {
        -1 => Push::Full,
        -2 => Push::Aborted,
        cpu => Push::Committed(cpu as u32),
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::mem;
    use std::slice;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Barrier, mpsc};
    use std::thread;
    use std::time::{Duration, Instant};

    const RING_SIZE: usize = 64 * 1024;
    const AA_WORD: u64 = u64::from_ne_bytes([0xaa; 8]);

    fn pin_to(cpu: usize) {
        // SAFETY: `set` is initialized before it is passed to `sched_setaffinity`.
        unsafe {
            let mut set: libc::cpu_set_t = mem::zeroed();
            libc::CPU_SET(cpu, &mut set);
            assert_eq!(
                libc::sched_setaffinity(0, mem::size_of::<libc::cpu_set_t>(), &set),
                0
            );
        }
    }

    fn available_cpus() -> Vec<usize> {
        // SAFETY: `set` is initialized by `sched_getaffinity` before it is inspected.
        unsafe {
            let mut set: libc::cpu_set_t = mem::zeroed();
            assert_eq!(
                libc::sched_getaffinity(0, mem::size_of::<libc::cpu_set_t>(), &mut set),
                0
            );
            (0..libc::CPU_SETSIZE as usize)
                .filter(|cpu| libc::CPU_ISSET(*cpu, &set))
                .collect()
        }
    }

    /// Pins the current thread and returns its registered rseq area with the matching CPU id.
    fn pinned_area() -> (ThreadArea, u32) {
        let cpu = available_cpus()[0];
        pin_to(cpu);
        let area = ThreadArea::current().expect("glibc did not register rseq");
        assert_eq!(area.cpu_id(), cpu as i32);
        (area, cpu as u32)
    }

    /// Returns the record header plus the payload rounded up to its eight-byte record size.
    fn total(len: usize) -> usize {
        record_total(len as u64) as usize
    }

    fn private(head: u64, tail: u64) -> Private {
        Private {
            head: AtomicU64::new(head),
            tail: AtomicU64::new(tail),
        }
    }

    fn ring_table(
        base: *mut u8,
        private: &Private,
        ring_size: u64,
        shared_tail: &AtomicU64,
    ) -> Vec<RingArgs> {
        let entry = RingArgs {
            base,
            private,
            mask: ring_size - 1,
            shared_tail,
        };
        vec![entry; libc::CPU_SETSIZE as usize]
    }

    struct SignalStopGuard<'a>(&'a AtomicBool);

    impl Drop for SignalStopGuard<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    /// Retries `push_record` after rseq aborts caused by preemption, which pinning does not prevent.
    ///
    /// The retry count is bounded so an implementation that aborts every attempt fails promptly.
    unsafe fn push_retrying(
        area: ThreadArea,
        rings: &[RingArgs],
        src: &[u8],
        stream: u64,
        seq: u64,
    ) -> Push {
        #[cfg(target_arch = "aarch64")]
        let mut small = [0_u8; 16];
        #[cfg(target_arch = "aarch64")]
        let source = if (1..16).contains(&src.len()) {
            small[..src.len()].copy_from_slice(src);
            small.as_ptr()
        } else {
            src.as_ptr()
        };
        #[cfg(not(target_arch = "aarch64"))]
        let source = src.as_ptr();
        let record = RecordArgs {
            len: src.len() as u64,
            stream,
            seq,
            src: source,
            header_len: 0,
            header: [0; 4],
        };
        // SAFETY: `source` remains live across every attempt and has the required readable span.
        unsafe { push_retrying_record(area, rings, &record) }
    }

    unsafe fn push_retrying_record(
        area: ThreadArea,
        rings: &[RingArgs],
        record: &RecordArgs,
    ) -> Push {
        for _ in 0..10_000 {
            // SAFETY: the caller provides a complete CPU table and valid record storage.
            let result = unsafe { push_record(area, rings.as_ptr(), record) };
            if result != Push::Aborted {
                return result;
            }
        }
        panic!("push aborted 10000 consecutive times");
    }

    #[test]
    /// Walks one committed record, then tries one byte too little capacity and exact capacity.
    fn full_boundaries_do_not_write() {
        let (area, cpu) = pinned_area();
        let payload = [0x35; 17];
        let record = RecordArgs {
            len: 24 + payload.len() as u64,
            stream: 7,
            seq: 11,
            src: payload.as_ptr(),
            header_len: 24,
            header: [
                0x0101_0101_0101_0101,
                0x0202_0202_0202_0202,
                0x0303_0303_0303_0303,
                0x0404_0404_0404_0404,
            ],
        };
        let needed = total(record.len as usize) as u64;
        let head0 = RING_SIZE as u64 + 64;
        let head1 = head0 + needed;
        let mut buffer = vec![AA_WORD; (RING_SIZE + needed as usize + 8) / 8];
        let private = private(head0, head0);
        let shared_tail = AtomicU64::new(head0);
        let rings = ring_table(
            buffer.as_mut_ptr().cast(),
            &private,
            RING_SIZE as u64,
            &shared_tail,
        );

        // SAFETY: the allocation covers the record, its cleared word, and this CPU owns `private`.
        let first = unsafe { push_retrying_record(area, &rings, &record) };
        assert_eq!(first, Push::Committed(cpu));
        assert_eq!(private.head.load(Ordering::Relaxed), head0);

        let original = buffer.clone();
        let exact_tail = head1 + needed + 8 - RING_SIZE as u64;
        // The section refreshes from the shared tail when the cached one has no room, so both
        // carry the same bound.
        private.tail.store(exact_tail - 1, Ordering::Release);
        shared_tail.store(exact_tail - 1, Ordering::Release);
        // SAFETY: the full check runs before the otherwise valid destination is written.
        let short = unsafe { push_retrying_record(area, &rings, &record) };
        assert_eq!(short, Push::Full);
        assert_eq!(private.head.load(Ordering::Relaxed), head0);
        assert_eq!(buffer, original);

        private.tail.store(exact_tail, Ordering::Release);
        shared_tail.store(exact_tail, Ordering::Release);
        // SAFETY: the allocation covers the fitting record, its cleared word, and this CPU owns it.
        let exact = unsafe { push_retrying_record(area, &rings, &record) };
        assert_eq!(exact, Push::Committed(cpu));
        assert_eq!(private.head.load(Ordering::Relaxed), head1);
        let bytes =
            unsafe { slice::from_raw_parts(buffer.as_ptr().cast::<u8>(), buffer.len() * 8) };
        let offset = head1 as usize & (RING_SIZE - 1);
        assert_eq!(
            u64::from_ne_bytes(bytes[offset..offset + 8].try_into().unwrap()),
            tag_for(head1),
        );
    }

    #[test]
    /// Places payloads immediately before a protected page and copies every length through
    /// one hundred bytes.
    ///
    /// An over-read inside the section faults. The first fault enters the abort handler and the
    /// retry faults again, so the test fails, most likely by the process dying on the second fault.
    fn layout_and_no_source_over_read() {
        let (area, cpu) = pinned_area();
        // SAFETY: the mapping is checked for failure, then split into one readable and one guard page.
        unsafe {
            let page_size = libc::sysconf(libc::_SC_PAGESIZE) as usize;
            let mapping = libc::mmap(
                ptr::null_mut(),
                page_size * 2,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            );
            assert_ne!(mapping, libc::MAP_FAILED);
            let guard = mapping.cast::<u8>().add(page_size);
            assert_eq!(libc::mprotect(guard.cast(), page_size, libc::PROT_NONE), 0);

            for (header_len, len) in [0, 8, 16, 24, 32]
                .into_iter()
                .flat_map(|header_len| (0..=100).map(move |len| (header_len, len)))
            {
                let readable = if cfg!(target_arch = "aarch64") && (1..16).contains(&len) {
                    16
                } else {
                    len
                };
                let src = guard.sub(readable);
                ptr::write_bytes(src, if readable > len { 0xff } else { 0 }, readable);
                for index in 0..len {
                    src.add(index).write(index as u8 ^ 0xa6);
                }
                let mut buffer = vec![AA_WORD; RING_SIZE / 8];
                let private = private(0, 0);
                let shared_tail = AtomicU64::new(0);
                let rings = ring_table(
                    buffer.as_mut_ptr().cast(),
                    &private,
                    RING_SIZE as u64,
                    &shared_tail,
                );
                let src = slice::from_raw_parts(src, len);
                let stream = 0x1020_3040_5060_7080;
                let seq = len as u64 + 0x1122;
                let record = RecordArgs {
                    len: (header_len + len) as u64,
                    stream,
                    seq,
                    src: src.as_ptr(),
                    header_len: header_len as u64,
                    header: [
                        0x0101_0101_0101_0101,
                        0x0202_0202_0202_0202,
                        0x0303_0303_0303_0303,
                        0x0404_0404_0404_0404,
                    ],
                };

                let check = |buffer: &[u64], pos: u64| {
                    // SAFETY: `buffer` is live, aligned, and viewed for exactly its byte length.
                    let buffer =
                        slice::from_raw_parts(buffer.as_ptr().cast::<u8>(), buffer.len() * 8);
                    let offset = (pos as usize) & (RING_SIZE - 1);
                    assert_eq!(
                        u64::from_ne_bytes(
                            buffer[offset + TAG_OFFSET..offset + TAG_OFFSET + 8]
                                .try_into()
                                .unwrap(),
                        ),
                        tag_for(pos),
                    );
                    assert_eq!(
                        u64::from_ne_bytes(
                            buffer[offset + LEN_OFFSET..offset + LEN_OFFSET + 8]
                                .try_into()
                                .unwrap(),
                        ),
                        (header_len + len) as u64,
                    );
                    assert_eq!(
                        u64::from_ne_bytes(
                            buffer[offset + STREAM_OFFSET..offset + STREAM_OFFSET + 8]
                                .try_into()
                                .unwrap(),
                        ),
                        stream,
                    );
                    assert_eq!(
                        u64::from_ne_bytes(
                            buffer[offset + SEQ_OFFSET..offset + SEQ_OFFSET + 8]
                                .try_into()
                                .unwrap(),
                        ),
                        seq,
                    );
                    let payload = offset + HEADER_LEN as usize;
                    let header =
                        slice::from_raw_parts(record.header.as_ptr().cast::<u8>(), header_len);
                    assert_eq!(&buffer[payload..payload + header_len], header);
                    assert_eq!(
                        &buffer[payload + header_len..payload + header_len + len],
                        src
                    );
                    if cfg!(not(target_arch = "aarch64")) || !(1..16).contains(&len) {
                        assert_eq!(
                            &buffer[payload + header_len + len..offset + total(header_len + len)],
                            vec![
                                0xaa;
                                total(header_len + len) - HEADER_LEN as usize - header_len - len
                            ],
                        );
                    }
                    assert_eq!(
                        u64::from_ne_bytes(
                            buffer[offset + total(header_len + len)
                                ..offset + total(header_len + len) + 8]
                                .try_into()
                                .unwrap(),
                        ),
                        0,
                    );
                    assert_eq!(private.head.load(Ordering::Relaxed), pos);
                };

                let result = push_retrying_record(area, &rings, &record);
                assert_eq!(result, Push::Committed(cpu));
                check(&buffer, 0);

                let second = total(header_len + len) as u64;
                let result = push_retrying_record(area, &rings, &record);
                assert_eq!(result, Push::Committed(cpu));
                check(&buffer, second);

                let empty = 4096_u64;
                private.head.store(empty, Ordering::Relaxed);
                let result = push_retrying_record(area, &rings, &record);
                assert_eq!(result, Push::Committed(cpu));
                check(&buffer, empty);
            }

            assert_eq!(libc::munmap(mapping, page_size * 2), 0);
        }
    }

    #[test]
    /// Clears a payload word that would otherwise look like a future record's tag.
    fn stale_payload_is_not_a_tag() {
        let (area, cpu) = pinned_area();
        let mut payload = [0_u8; 32];
        payload[..8].copy_from_slice(&tag_for(96).to_ne_bytes());
        let mut buffer = vec![0_u64; (64 + total(payload.len()) + 8) / 8];
        let private = private(0, 8);
        let tails = AtomicU64::new(0);
        let rings = ring_table(buffer.as_mut_ptr().cast(), &private, 64, &tails);

        // SAFETY: the allocation covers each record and cleared word, and this CPU owns `private`.
        let first = unsafe { push_retrying(area, &rings, &payload, 7, 11) };
        assert_eq!(first, Push::Committed(cpu));

        tails.store(64, Ordering::Release);
        // SAFETY: the allocation covers each record and cleared word, and this CPU owns `private`.
        let second = unsafe { push_retrying(area, &rings, &[], 7, 12) };
        assert_eq!(second, Push::Committed(cpu));

        tails.store(96, Ordering::Release);
        assert_eq!(buffer[4], 0);

        // SAFETY: the allocation covers each record and cleared word, and this CPU owns `private`.
        let third = unsafe { push_retrying(area, &rings, &[], 7, 13) };
        assert_eq!(third, Push::Committed(cpu));
        assert_eq!(private.head.load(Ordering::Relaxed), 96);
        assert_eq!(buffer[4], tag_for(96));
    }

    #[test]
    fn refresh_only_when_full() {
        let (area, cpu) = pinned_area();
        let mut buffer = vec![0_u64; RING_SIZE / 8];
        let private = private(0, 128);
        let shared_tail = AtomicU64::new(256);
        let rings = ring_table(
            buffer.as_mut_ptr().cast(),
            &private,
            RING_SIZE as u64,
            &shared_tail,
        );
        let payload = [0x5a; 16];

        // SAFETY: the table and record storage remain live and cover each attempted write.
        assert_eq!(
            unsafe { push_retrying(area, &rings, &payload, 1, 0) },
            Push::Committed(cpu)
        );
        assert_eq!(private.tail.load(Ordering::Relaxed), 128);

        private
            .head
            .store(RING_SIZE as u64 + 128, Ordering::Relaxed);
        // SAFETY: the stale tail rejects this position, while the acquired shared tail admits it.
        assert_eq!(
            unsafe { push_retrying(area, &rings, &payload, 1, 1) },
            Push::Committed(cpu)
        );
        assert_eq!(private.tail.load(Ordering::Relaxed), 256);

        private
            .head
            .store(RING_SIZE as u64 + 256, Ordering::Relaxed);
        shared_tail.store(256, Ordering::Release);
        // SAFETY: the room checks return before writing the otherwise valid destination.
        assert_eq!(
            unsafe { push_retrying(area, &rings, &payload, 1, 2) },
            Push::Full
        );
        assert_eq!(private.tail.load(Ordering::Relaxed), 256);
    }

    /// Accepts `SIGUSR1` so delivery can interrupt rseq without terminating the test process.
    extern "C" fn ignore_signal(_: libc::c_int) {}

    fn thread_id() -> libc::pid_t {
        // SAFETY: `gettid` has no pointer arguments or caller obligations.
        unsafe { libc::syscall(libc::SYS_gettid) as libc::pid_t }
    }

    fn send_signal(tid: libc::pid_t) {
        // SAFETY: `tgkill` receives the current process and a thread id obtained from `gettid`.
        unsafe {
            libc::syscall(libc::SYS_tgkill, libc::getpid(), tid, libc::SIGUSR1);
        }
    }

    /// Derives a nonconstant record length from its writer and per-writer sequence number.
    fn record_len(writer: usize, index: u64) -> usize {
        16 + (index as usize * 7919 + writer * 101) % (8 * 1024 - 15)
    }

    /// Encodes a writer id, sequence number, and deterministic payload into one test record.
    fn fill_record(record: &mut [u8], writer: usize, index: u64) {
        record[..8].copy_from_slice(&(writer as u64).to_ne_bytes());
        record[8..16].copy_from_slice(&index.to_ne_bytes());
        for (offset, byte) in record[16..].iter_mut().enumerate() {
            *byte = ((writer as u64 * 31) ^ (index * 17) ^ (offset + 16) as u64) as u8;
        }
    }

    /// Verifies a consumed record's writer sequence and contents, then advances that writer's
    /// expectation.
    fn check_record(record: &[u8], expected: &mut [u64]) {
        let writer = u64::from_ne_bytes(record[..8].try_into().unwrap()) as usize;
        let index = u64::from_ne_bytes(record[8..16].try_into().unwrap());
        assert!(writer < expected.len());
        assert_eq!(index, expected[writer]);
        assert_eq!(record.len(), record_len(writer, index));
        let mut wanted = vec![0; record.len()];
        fill_record(&mut wanted, writer, index);
        assert_eq!(record, wanted);
        expected[writer] += 1;
    }

    #[test]
    /// Runs two signalled writers pinned to one CPU while a second CPU consumes their shared ring.
    ///
    /// The consumer must see every writer's records in order and no corrupted record. This catches
    /// two writers committing into one ring slot or publishing a partial record.
    fn same_cpu_writers_are_serialized() {
        const WRITERS: usize = 2;

        // SAFETY: the handler has C ABI and remains valid for the process lifetime.
        unsafe {
            let mut action: libc::sigaction = mem::zeroed();
            action.sa_sigaction = ignore_signal as *const () as usize;
            action.sa_flags = libc::SA_RESTART;
            libc::sigemptyset(&mut action.sa_mask);
            assert_eq!(libc::sigaction(libc::SIGUSR1, &action, ptr::null_mut()), 0);
        }
        let cpus = available_cpus();
        assert!(cpus.len() >= 2, "test requires at least two available CPUs");
        let writer_cpu = cpus[0];
        let other_cpu = cpus[1];
        let private = private(0, 0);
        let tails = AtomicU64::new(0);
        let bytes = (0..(RING_SIZE + total(8 * 1024)) / 8)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>();
        let active = AtomicUsize::new(WRITERS);
        let start = Barrier::new(WRITERS + 1);
        let (tid_tx, tid_rx) = mpsc::channel();
        let signal_stop = AtomicBool::new(false);

        thread::scope(|scope| {
            let private = &private;
            let tails = &tails;
            let bytes = &bytes;
            let active = &active;
            let start = &start;
            let signal_stop = &signal_stop;
            let _signal_stop_guard = SignalStopGuard(signal_stop);
            let mut writers = Vec::new();
            for writer_id in 0..WRITERS {
                let writer_tid = tid_tx.clone();
                writers.push(scope.spawn(move || {
                    let base = bytes.as_ptr() as *mut u8;
                    pin_to(writer_cpu);
                    let area = ThreadArea::current().expect("glibc did not register rseq");
                    assert_eq!(area.cpu_id(), writer_cpu as i32);
                    let rings = ring_table(base, private, RING_SIZE as u64, tails);
                    writer_tid.send(thread_id()).unwrap();
                    start.wait();
                    let deadline = Instant::now() + Duration::from_secs(3);
                    let mut records = 0_u64;
                    let mut aborts = 0_u64;
                    let mut record = vec![0; 8 * 1024];

                    while Instant::now() < deadline {
                        let len = record_len(writer_id, records);
                        fill_record(&mut record[..len], writer_id, records);
                        let args = RecordArgs {
                            len: len as u64,
                            stream: writer_id as u64,
                            seq: records,
                            src: record[16..].as_ptr(),
                            header_len: 16,
                            header: [writer_id as u64, records, 0, 0],
                        };
                        // SAFETY: the allocation covers wrapped records and rseq serializes writers.
                        let result = unsafe { push_record(area, rings.as_ptr(), &args) };
                        match result {
                            Push::Committed(cpu) => {
                                assert_eq!(cpu, writer_cpu as u32);
                                records += 1;
                            }
                            Push::Full => {
                                thread::yield_now();
                            }
                            Push::Aborted => aborts += 1,
                        }
                    }

                    active.fetch_sub(1, Ordering::Release);
                    (records, aborts)
                }));
            }
            drop(tid_tx);
            let writer_tids: Vec<_> = (0..WRITERS).map(|_| tid_rx.recv().unwrap()).collect();

            let consumer = scope.spawn(move || {
                let base = bytes.as_ptr() as *mut u8;
                pin_to(other_cpu);
                let mut tail_value = 0_u64;
                let mut expected = vec![0_u64; WRITERS];

                loop {
                    let offset = (tail_value as usize) & (RING_SIZE - 1);
                    // SAFETY: every record position is eight-aligned in this allocation.
                    let tag = unsafe { &*base.add(offset).cast::<AtomicU64>() };
                    if tag.load(Ordering::Acquire) == tag_for(tail_value) {
                        // SAFETY: the acquired tag exposes a complete header at this ring position.
                        let len = unsafe {
                            ptr::read_unaligned(base.add(offset + LEN_OFFSET).cast::<u64>())
                                as usize
                        };
                        assert!((16..=8 * 1024).contains(&len));
                        // SAFETY: the acquired tag exposes the remaining header fields.
                        let stream = unsafe {
                            ptr::read_unaligned(base.add(offset + STREAM_OFFSET).cast::<u64>())
                        };
                        // SAFETY: the acquired tag exposes the remaining header fields.
                        let seq = unsafe {
                            ptr::read_unaligned(base.add(offset + SEQ_OFFSET).cast::<u64>())
                        };
                        assert!(stream < WRITERS as u64);
                        assert_eq!(seq, expected[stream as usize]);
                        // SAFETY: the allocation includes enough trailing bytes for a wrapped record.
                        let record = unsafe {
                            slice::from_raw_parts(base.add(offset + HEADER_LEN as usize), len)
                        };
                        check_record(record, &mut expected);
                        tail_value += total(len) as u64;
                        tails.store(tail_value, Ordering::Release);
                        continue;
                    }
                    if active.load(Ordering::Acquire) == 0
                        && tag.load(Ordering::Acquire) != tag_for(tail_value)
                    {
                        break;
                    }
                    std::hint::spin_loop();
                }
                expected
            });

            let signaler = scope.spawn(move || {
                pin_to(other_cpu);
                while !signal_stop.load(Ordering::Acquire) {
                    for &tid in &writer_tids {
                        send_signal(tid);
                    }
                }
            });

            start.wait();
            let results: Vec<_> = writers
                .into_iter()
                .map(|writer| writer.join().unwrap())
                .collect();
            let consumed = consumer.join().unwrap();
            signal_stop.store(true, Ordering::Release);
            signaler.join().unwrap();

            let counts: Vec<_> = results.iter().map(|&(count, _)| count).collect();
            assert_eq!(consumed, counts);
            assert!(
                counts.iter().all(|&count| count >= 1000),
                "per-writer (records, aborts): {results:?}"
            );
            assert!(
                results.iter().map(|&(_, aborts)| aborts).sum::<u64>() > 0,
                "per-writer (records, aborts): {results:?}"
            );
        });
    }

    #[test]
    /// Finds the descriptor published by a completed `push_record` and inspects its instruction
    /// boundaries.
    ///
    /// It requires glibc's abort signature, an arming store immediately before `start_ip`, and a
    /// commit store immediately before `post_commit_offset`, catching a missing signature or stores
    /// outside the declared critical section.
    fn descriptor_brackets_arming_and_commit() {
        let (area, cpu) = pinned_area();
        let payload = [0x5a; 8];
        let mut buffer = vec![AA_WORD; (RING_SIZE + total(payload.len()) + 8) / 8];
        let private = private(0, 0);
        let shared_tail = AtomicU64::new(0);
        let rings = ring_table(
            buffer.as_mut_ptr().cast(),
            &private,
            RING_SIZE as u64,
            &shared_tail,
        );
        let mut descriptor_address = 0_u64;

        for _ in 0..10_000 {
            private.head.store(0, Ordering::Relaxed);
            buffer[0] = AA_WORD;
            // SAFETY: the test allocations cover the record and only this CPU writes `private`.
            let result = unsafe { push_retrying(area, &rings, &payload, 7, 11) };
            assert_eq!(result, Push::Committed(cpu));
            // SAFETY: offset 8 is the registered thread area's aligned `rseq_cs` field.
            descriptor_address = unsafe { ptr::read_volatile(area.ptr.add(8).cast::<u64>()) };
            if descriptor_address != 0 {
                break;
            }
        }
        assert_ne!(descriptor_address, 0);

        // SAFETY: a nonzero `rseq_cs` value points to this call site's static descriptor.
        let descriptor = unsafe { &*(descriptor_address as *const [u64; 4]) };
        assert_eq!(descriptor[0], 0);

        // SAFETY: the descriptor points into this function's emitted instructions.
        let signature = unsafe { ptr::read_unaligned((descriptor[3] - 4) as *const u32) };

        #[cfg(target_arch = "aarch64")]
        {
            // `0xd428bc00` is `brk #0x45e0`, glibc's `RSEQ_SIG`, read from `abort_ip - 4`.
            assert_eq!(signature, 0xd428bc00);
            // SAFETY: the descriptor brackets aligned AArch64 instructions in this function.
            let arming = unsafe { ptr::read_unaligned((descriptor[1] - 4) as *const u32) };
            // SAFETY: the descriptor brackets aligned AArch64 instructions in this function.
            let commit =
                unsafe { ptr::read_unaligned((descriptor[1] + descriptor[2] - 4) as *const u32) };
            // With mask `0xFFFF_FC00`, `0xF900_0400` is a 64-bit `str` at immediate offset 8
            // with any registers. It is read before `start_ip` as the arming store to rseq_cs.
            assert_eq!(arming & 0xffff_fc00, 0xf900_0400);
            // With the same mask, `0xC89F_FC00` is a 64-bit `stlr` with any registers. It is read
            // before `start_ip + post_commit_offset` as the commit store to the tag.
            assert_eq!(commit & 0xffff_fc00, 0xc89f_fc00);
        }

        #[cfg(target_arch = "x86_64")]
        {
            // `0x53053053` is glibc's `RSEQ_SIG`, read from the four bytes before `abort_ip`.
            assert_eq!(signature, 0x53053053);
            // SAFETY: the descriptor's start follows at least the five-byte arming instruction.
            let arming = unsafe { slice::from_raw_parts((descriptor[1] - 5) as *const u8, 5) };
            // `byte & 0xF8 == 0x48` is REX.W and `0x89` is `mov r64` to memory. These ModRM
            // checks read `start_ip - 5` and accept `disp8(%reg)` with displacement 8, without SIB.
            let arming_without_sib = arming[1] & 0xf8 == 0x48
                && arming[2] == 0x89
                && arming[3] & 0xc0 == 0x40
                && arming[3] & 0x07 != 4
                && arming[4] == 0x08;
            // The same REX.W `mov r64` to memory at `start_ip - 5` uses SIB when the base is
            // rsp/r12.
            let arming_with_sib = arming[0] & 0xf8 == 0x48
                && arming[1] == 0x89
                && arming[2] & 0xc7 == 0x44
                && arming[3] == 0x24
                && arming[4] == 0x08;
            assert!(arming_without_sib || arming_with_sib);

            let post_commit = descriptor[1] + descriptor[2];
            // SAFETY: the post-commit address follows at least the four-byte commit instruction.
            let commit = unsafe { slice::from_raw_parts((post_commit - 4) as *const u8, 4) };
            // These bytes before `start_ip + post_commit_offset` are REX.W `mov r64` to memory.
            // The ModRM form is `(%reg)` except bases rsp/r12 and rbp/r13, which need other forms.
            let commit_without_suffix = commit[1] & 0xf8 == 0x48
                && commit[2] == 0x89
                && commit[3] & 0xc0 == 0
                && !matches!(commit[3] & 0x07, 4 | 5);
            // This is the SIB `(%reg)` form for an rsp/r12 base, read before the commit boundary.
            let commit_with_sib = commit[0] & 0xf8 == 0x48
                && commit[1] == 0x89
                && commit[2] & 0xc7 == 0x04
                && commit[3] == 0x24;
            // This is the zero-displacement form required for an rbp/r13 base before the commit
            // boundary.
            let commit_with_displacement = commit[0] & 0xf8 == 0x48
                && commit[1] == 0x89
                && commit[2] & 0xc7 == 0x45
                && commit[3] == 0x00;
            assert!(commit_without_suffix || commit_with_sib || commit_with_displacement);

            let (commit_start, commit_rex, commit_modrm) = if commit_without_suffix {
                (post_commit - 3, commit[1], commit[3])
            } else {
                (post_commit - 4, commit[0], commit[2])
            };
            // SAFETY: the commit store is immediately preceded by a four-byte `orq $1, %reg`.
            let tag_or = unsafe { slice::from_raw_parts((commit_start - 4) as *const u8, 4) };
            assert_eq!(tag_or[0] & 0xf8, 0x48);
            assert_eq!(tag_or[1], 0x83);
            assert_eq!(tag_or[2] & 0xf8, 0xc8);
            assert_eq!(tag_or[3], 0x01);

            let tag_register = (tag_or[2] & 0x07) | ((tag_or[0] & 0x01) << 3);
            let store_register = ((commit_modrm >> 3) & 0x07) | ((commit_rex & 0x04) << 1);
            assert_eq!(store_register, tag_register);
        }
    }

    #[test]
    /// Exercises header words + `< 16 B` payloads under continuous `SIGUSR1` aborts.
    fn short_payloads_with_header_under_signals() {
        // SAFETY: the handler has C ABI and remains valid for the process lifetime.
        unsafe {
            let mut action: libc::sigaction = mem::zeroed();
            action.sa_sigaction = ignore_signal as *const () as usize;
            action.sa_flags = libc::SA_RESTART;
            libc::sigemptyset(&mut action.sa_mask);
            assert_eq!(libc::sigaction(libc::SIGUSR1, &action, ptr::null_mut()), 0);
        }
        let cpus = available_cpus();
        assert!(cpus.len() >= 2, "test requires at least two available CPUs");
        let writer_cpu = cpus[0];
        let other_cpu = cpus[1];
        let private = private(0, 0);
        let tails = AtomicU64::new(0);
        let bytes = (0..(RING_SIZE + total(64)) / 8)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>();
        let active = AtomicBool::new(true);
        let signal_stop = AtomicBool::new(false);
        let (tid_tx, tid_rx) = mpsc::channel();

        thread::scope(|scope| {
            let private = &private;
            let tails = &tails;
            let bytes = &bytes;
            let active = &active;
            let signal_stop = &signal_stop;
            let _guard = SignalStopGuard(signal_stop);

            let writer = scope.spawn(move || {
                let base = bytes.as_ptr() as *mut u8;
                pin_to(writer_cpu);
                let offset = rseq_offset().expect("glibc did not register rseq");
                // SAFETY: `offset` was obtained from `rseq_offset()`.
                let area = unsafe { ThreadArea::from_offset(offset) };
                assert_eq!(area.cpu_id(), writer_cpu as i32);
                let rings = ring_table(base, private, RING_SIZE as u64, tails);
                tid_tx.send(thread_id()).unwrap();

                let deadline = Instant::now() + Duration::from_secs(1);
                let mut seq = 0_u64;
                let mut aborts = 0_u64;
                let mut buf = [0_u8; 16];
                while Instant::now() < deadline {
                    let header_len = ((seq as usize) % 5) * 8; // 0, 8, 16, 24, 32
                    let payload_len = (seq as usize) % 16; // 0..=15
                    for (i, b) in buf[..payload_len].iter_mut().enumerate() {
                        *b = ((seq as u8).wrapping_mul(29)) ^ (i as u8);
                    }
                    let header = [
                        seq.wrapping_add(1),
                        seq.wrapping_add(2),
                        seq.wrapping_add(3),
                        seq.wrapping_add(4),
                    ];
                    let args = RecordArgs {
                        len: (header_len + payload_len) as u64,
                        stream: header_len as u64,
                        seq,
                        src: buf.as_ptr(),
                        header_len: header_len as u64,
                        header,
                    };
                    // SAFETY: allocation covers wrapped records; single writer on this CPU.
                    match unsafe { push_record(area, rings.as_ptr(), &args) } {
                        Push::Committed(cpu) => {
                            assert_eq!(cpu, writer_cpu as u32);
                            seq += 1;
                        }
                        Push::Full => thread::yield_now(),
                        Push::Aborted => aborts += 1,
                    }
                }
                active.store(false, Ordering::Release);
                (seq, aborts)
            });

            let tid = tid_rx.recv().unwrap();
            let signaler = scope.spawn(move || {
                pin_to(other_cpu);
                while !signal_stop.load(Ordering::Acquire) {
                    send_signal(tid);
                }
            });

            let consumer = scope.spawn(move || {
                let base = bytes.as_ptr() as *mut u8;
                pin_to(other_cpu);
                let mut tail_value = 0_u64;
                let mut expected_seq = 0_u64;

                loop {
                    let offset = (tail_value as usize) & (RING_SIZE - 1);
                    // SAFETY: record positions are 8-byte aligned inside `bytes`.
                    let tag = unsafe { &*base.add(offset).cast::<AtomicU64>() };
                    if tag.load(Ordering::Acquire) == tag_for(tail_value) {
                        // SAFETY: acquired tag publishes the header and payload.
                        let len = unsafe {
                            ptr::read_unaligned(base.add(offset + LEN_OFFSET).cast::<u64>())
                                as usize
                        };
                        let stream = unsafe {
                            ptr::read_unaligned(base.add(offset + STREAM_OFFSET).cast::<u64>())
                        };
                        let seq = unsafe {
                            ptr::read_unaligned(base.add(offset + SEQ_OFFSET).cast::<u64>())
                        };
                        assert_eq!(seq, expected_seq);
                        let header_len = ((seq as usize) % 5) * 8;
                        let payload_len = (seq as usize) % 16;
                        assert_eq!(stream, header_len as u64);
                        assert_eq!(len, header_len + payload_len);
                        let record = unsafe {
                            slice::from_raw_parts(base.add(offset + HEADER_LEN as usize), len)
                        };
                        let expected_header = [
                            seq.wrapping_add(1),
                            seq.wrapping_add(2),
                            seq.wrapping_add(3),
                            seq.wrapping_add(4),
                        ];
                        let expected_header_bytes = unsafe {
                            slice::from_raw_parts(
                                expected_header.as_ptr().cast::<u8>(),
                                header_len,
                            )
                        };
                        assert_eq!(&record[..header_len], expected_header_bytes);
                        for (i, &b) in record[header_len..].iter().enumerate() {
                            assert_eq!(b, ((seq as u8).wrapping_mul(29)) ^ (i as u8));
                        }
                        expected_seq += 1;
                        tail_value += total(len) as u64;
                        tails.store(tail_value, Ordering::Release);
                        continue;
                    }
                    if !active.load(Ordering::Acquire)
                        && tag.load(Ordering::Acquire) != tag_for(tail_value)
                    {
                        break;
                    }
                    std::hint::spin_loop();
                }
                expected_seq
            });

            let (pushed, aborts) = writer.join().unwrap();
            let consumed = consumer.join().unwrap();
            signal_stop.store(true, Ordering::Release);
            signaler.join().unwrap();

            assert_eq!(consumed, pushed);
            assert!(pushed >= 1000, "pushed={pushed}, aborts={aborts}");
            assert!(aborts > 0, "expected SIGUSR1 aborts, pushed={pushed}");
        });
    }
}
