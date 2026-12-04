//! Intrusive timer wheel driven by caller-supplied absolute u64 ticks.
//! Each of thirteen levels uses one five-bit timestamp digit; the top digit has four bits.

/// Sentinel index for an empty link.
pub const NIL: u32 = u32::MAX;

pub const DEFAULT_LEVELS: usize = 13;
pub const DEFAULT_SLOTS: usize = 32;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WheelPosition {
    #[default]
    Unlinked,
    Linked {
        level: u8,
        slot: u8,
    },
}

/// Intrusive doubly-linked list pointers stored on each timer wheel entry.
#[derive(Clone, Copy)]
pub struct WheelLinks {
    pub(crate) prev: u32,
    pub(crate) next: u32,
}

impl WheelLinks {
    pub const fn new() -> Self {
        Self { prev: NIL, next: NIL }
    }
}

impl Default for WheelLinks {
    fn default() -> Self {
        Self::new()
    }
}

pub trait WheelEntry {
    fn deadline(&self) -> u64;
    fn wheel_links(&self) -> &WheelLinks;
    fn wheel_links_mut(&mut self) -> &mut WheelLinks;
    fn wheel_position(&self) -> WheelPosition;
    fn set_wheel_position(&mut self, position: WheelPosition);
}

#[derive(Clone, Copy)]
struct ListHead {
    first: u32,
    last: u32,
}

impl ListHead {
    const fn new() -> Self {
        Self { first: NIL, last: NIL }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.first == NIL
    }

    fn push_back<T: WheelEntry>(&mut self, entries: &mut [T], idx: u32) {
        debug_assert!(idx != NIL);
        let links = entries[idx as usize].wheel_links_mut();
        links.prev = self.last;
        links.next = NIL;
        if self.last != NIL {
            entries[self.last as usize].wheel_links_mut().next = idx;
        } else {
            self.first = idx;
        }
        self.last = idx;
    }

    fn remove<T: WheelEntry>(&mut self, entries: &mut [T], idx: u32) {
        debug_assert!(idx != NIL);
        let &WheelLinks { prev, next } = entries[idx as usize].wheel_links();
        if prev != NIL {
            entries[prev as usize].wheel_links_mut().next = next;
        } else {
            self.first = next;
        }
        if next != NIL {
            entries[next as usize].wheel_links_mut().prev = prev;
        } else {
            self.last = prev;
        }
        let links = entries[idx as usize].wheel_links_mut();
        links.prev = NIL;
        links.next = NIL;
    }

    fn pop_front<T: WheelEntry>(&mut self, entries: &mut [T]) -> Option<u32> {
        if self.first == NIL {
            return None;
        }
        let idx = self.first;
        let next = entries[idx as usize].wheel_links().next;
        self.first = next;
        if next != NIL {
            entries[next as usize].wheel_links_mut().prev = NIL;
        } else {
            self.last = NIL;
        }
        let links = entries[idx as usize].wheel_links_mut();
        links.prev = NIL;
        links.next = NIL;
        Some(idx)
    }
}

pub struct TimerWheel {
    current_tick: u64,
    next_boundary: u64,
    active_levels: u16,
    pending: [u32; DEFAULT_LEVELS],
    levels: [[ListHead; DEFAULT_SLOTS]; DEFAULT_LEVELS],
}

impl TimerWheel {
    pub const fn new(initial_tick: u64) -> Self {
        Self {
            current_tick: initial_tick,
            next_boundary: u64::MAX,
            active_levels: 0,
            pending: [0; DEFAULT_LEVELS],
            levels: [[ListHead::new(); DEFAULT_SLOTS]; DEFAULT_LEVELS],
        }
    }

    #[inline]
    pub const fn current_tick(&self) -> u64 {
        self.current_tick
    }

    #[cfg(all(test, not(miri)))]
    pub fn has_pending(&self) -> bool {
        self.active_levels != 0
    }

    /// The entry's deadline must be after the current tick.
    pub fn insert<T: WheelEntry>(&mut self, entries: &mut [T], idx: u32) {
        debug_assert!(idx != NIL, "invalid timer index");
        debug_assert!(
            matches!(
                entries[idx as usize].wheel_position(),
                WheelPosition::Unlinked
            ),
            "timer is already linked"
        );
        let deadline = entries[idx as usize].deadline();
        debug_assert!(deadline > self.current_tick, "timer is due");
        let (level, slot) = Self::place(self.current_tick, deadline);
        self.link(entries, idx, level, slot);
        let boundary = Self::bucket_boundary(self.current_tick, level, slot as u32);
        if boundary < self.next_boundary {
            self.next_boundary = boundary;
        }
    }

    pub fn remove<T: WheelEntry>(&mut self, entries: &mut [T], idx: u32) -> bool {
        debug_assert!(idx != NIL, "invalid timer index");
        let WheelPosition::Linked { level, slot } = entries[idx as usize].wheel_position() else {
            return false;
        };
        let (level, slot) = (level as usize, slot as usize);
        debug_assert!(
            level < DEFAULT_LEVELS && slot < DEFAULT_SLOTS,
            "invalid wheel position"
        );
        self.levels[level][slot].remove(entries, idx);
        entries[idx as usize].set_wheel_position(WheelPosition::Unlinked);
        if self.levels[level][slot].is_empty() {
            self.pending[level] &= !(1 << slot);
            if self.pending[level] == 0 {
                self.active_levels &= !(1 << level);
            }
            self.next_boundary = self.compute_next_boundary();
        }
        true
    }

    /// `now_tick` must not be before the current tick.
    #[inline]
    pub fn advance_to<T: WheelEntry>(
        &mut self,
        entries: &mut [T],
        now_tick: u64,
        expired: &mut Vec<u32>,
    ) {
        debug_assert!(now_tick >= self.current_tick, "timer tick regressed");
        if now_tick < self.next_boundary {
            self.current_tick = now_tick;
            return;
        }
        self.advance_slow(entries, now_tick, expired);
    }

    #[cold]
    #[inline(never)]
    fn advance_slow<T: WheelEntry>(
        &mut self,
        entries: &mut [T],
        now_tick: u64,
        expired: &mut Vec<u32>,
    ) {
        while self.active_levels != 0 && self.next_boundary <= now_tick {
            let boundary = self.next_boundary;
            let level = self.active_levels.trailing_zeros() as usize;
            let slot = self.pending[level].trailing_zeros() as usize;
            debug_assert_eq!(
                Self::bucket_boundary(self.current_tick, level, slot as u32),
                boundary
            );
            self.current_tick = boundary;
            let mut detached = std::mem::replace(&mut self.levels[level][slot], ListHead::new());
            self.pending[level] &= !(1 << slot);
            if self.pending[level] == 0 {
                self.active_levels &= !(1 << level);
            }
            while let Some(idx) = detached.pop_front(entries) {
                entries[idx as usize].set_wheel_position(WheelPosition::Unlinked);
                let deadline = entries[idx as usize].deadline();
                if deadline <= boundary {
                    debug_assert!(deadline == boundary, "timer passed its deadline");
                    expired.push(idx);
                } else {
                    let (new_level, new_slot) = Self::place(boundary, deadline);
                    debug_assert!(new_level < level, "cascade did not descend");
                    self.link(entries, idx, new_level, new_slot);
                }
            }
            self.next_boundary = self.compute_next_boundary();
        }
        self.current_tick = now_tick;
    }

    fn link<T: WheelEntry>(&mut self, entries: &mut [T], idx: u32, level: usize, slot: usize) {
        entries[idx as usize].set_wheel_position(WheelPosition::Linked {
            level: level as u8,
            slot: slot as u8,
        });
        self.levels[level][slot].push_back(entries, idx);
        self.pending[level] |= 1 << slot;
        self.active_levels |= 1 << level;
    }

    fn place(current: u64, deadline: u64) -> (usize, usize) {
        let bit = 63 - (current ^ deadline).leading_zeros();
        let level = (bit / 5) as usize;
        (level, ((deadline >> (5 * level)) & 31) as usize)
    }

    #[inline]
    fn bucket_boundary(current_tick: u64, level: usize, slot: u32) -> u64 {
        let shift = 5 * level;
        let prefix = if level == 12 {
            0
        } else {
            (current_tick >> (shift + 5)) << (shift + 5)
        };
        prefix | (u64::from(slot) << shift)
    }

    #[inline]
    fn compute_next_boundary(&self) -> u64 {
        if self.active_levels == 0 {
            return u64::MAX;
        }
        let level = self.active_levels.trailing_zeros() as usize;
        let pending = self.pending[level];
        debug_assert!(pending != 0, "active level has no pending buckets");
        #[cfg(debug_assertions)]
        {
            let shift = 5 * level;
            let digit = ((self.current_tick >> shift) & 31) as u32;
            let above = if digit == 31 {
                0
            } else {
                u32::MAX << (digit + 1)
            };
            debug_assert!(
                pending & !above == 0,
                "occupied bucket is not ahead of current time"
            );
            debug_assert!(
                level != 12 || pending & 0xffff0000 == 0,
                "invalid top-level bucket"
            );
        }
        let slot = pending.trailing_zeros();
        let boundary = Self::bucket_boundary(self.current_tick, level, slot);
        debug_assert!(
            boundary > self.current_tick,
            "bucket boundary is not future"
        );
        boundary
    }

    #[cfg(all(test, not(miri)))]
    fn next_boundary(&self) -> Option<u64> {
        if self.active_levels == 0 {
            None
        } else {
            Some(self.next_boundary)
        }
    }
}

// The wheel has no unsafe code, so its tests (including the 1024-entry
// workload controls and the seeded model test) do not run under Miri.
#[cfg(all(test, not(miri)))]
#[path = "timer_wheel/benchmark_workloads.rs"]
pub mod benchmark_workloads;

#[cfg(all(test, not(miri)))]
#[path = "timer_wheel/membership_tests.rs"]
mod membership_tests;

#[cfg(all(test, not(miri)))]
#[path = "timer_wheel/boundary_tests.rs"]
mod boundary_tests;

#[cfg(all(test, not(miri)))]
#[path = "timer_wheel/model_tests.rs"]
mod model_tests;

#[cfg(all(test, not(miri)))]
mod tests {
    use super::*;

    #[derive(Default, Clone)]
    struct TestTimer {
        links: WheelLinks,
        deadline: u64,
        position: WheelPosition,
    }

    impl WheelEntry for TestTimer {
        fn deadline(&self) -> u64 {
            self.deadline
        }
        fn wheel_links(&self) -> &WheelLinks {
            &self.links
        }
        fn wheel_links_mut(&mut self) -> &mut WheelLinks {
            &mut self.links
        }
        fn wheel_position(&self) -> WheelPosition {
            self.position
        }
        fn set_wheel_position(&mut self, position: WheelPosition) {
            self.position = position;
        }
    }

    fn make_timers(deadlines: &[u64]) -> Vec<TestTimer> {
        deadlines
            .iter()
            .map(|&d| TestTimer {
                links: WheelLinks::new(),
                deadline: d,
                position: WheelPosition::Unlinked,
            })
            .collect()
    }

    #[test]
    fn test_expire_order() {
        let mut timers = make_timers(&[10, 5, 15, 3, 20]);
        let mut wheel: TimerWheel = TimerWheel::new(0);

        for i in 0..5 {
            wheel.insert(&mut timers, i);
        }

        let mut expired = Vec::new();
        wheel.advance_to(&mut timers, 25, &mut expired);

        // Should expire in deadline order: 3, 5, 10, 15, 20
        let deadlines: Vec<_> = expired
            .iter()
            .map(|&i| timers[i as usize].deadline)
            .collect();
        assert_eq!(deadlines, vec![3, 5, 10, 15, 20]);
    }
}
