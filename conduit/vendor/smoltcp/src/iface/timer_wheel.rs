// Derived from the switch project's src/timer_wheel.rs and src/intrusive/, adapted for smoltcp.
//! Intrusive timer wheel driven by caller-supplied absolute u64 ticks.
//! Each of four levels uses one five-bit timestamp digit; the top level wraps.

/// Sentinel value for "no link".
pub(crate) const NIL: u32 = u32::MAX;

/// Intrusive links for the timer wheel's doubly-linked bucket lists.
#[derive(Clone, Copy, Debug, Default)]
#[repr(C)]
pub(crate) struct IntrusiveLinks {
    pub(crate) prev: u32,
    pub(crate) next: u32,
}

impl IntrusiveLinks {
    pub(crate) const fn new() -> Self {
        Self {
            prev: NIL,
            next: NIL,
        }
    }
}

/// Entry that can be linked into the timer wheel.
pub(crate) trait WheelEntry {
    fn links(&self) -> &IntrusiveLinks;
    fn links_mut(&mut self) -> &mut IntrusiveLinks;
    fn deadline(&self) -> u64;
    fn wheel_position(&self) -> WheelPosition;
    fn set_wheel_position(&mut self, position: WheelPosition);
}

/// Head of an intrusive doubly-linked list.
#[derive(Clone, Copy, Debug, Default)]
struct ListHead {
    first: u32,
    last: u32,
}

impl ListHead {
    const fn new() -> Self {
        Self {
            first: NIL,
            last: NIL,
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.first == NIL
    }

    /// Push to back. O(1).
    fn push_back<T: WheelEntry>(&mut self, entries: &mut [T], idx: u32) {
        debug_assert!(idx != NIL);
        let links = entries[idx as usize].links_mut();
        links.prev = self.last;
        links.next = NIL;

        if self.last != NIL {
            entries[self.last as usize].links_mut().next = idx;
        } else {
            self.first = idx;
        }
        self.last = idx;
    }

    /// Remove by index. O(1).
    fn remove<T: WheelEntry>(&mut self, entries: &mut [T], idx: u32) {
        debug_assert!(idx != NIL);
        let prev = entries[idx as usize].links().prev;
        let next = entries[idx as usize].links().next;

        if prev != NIL {
            entries[prev as usize].links_mut().next = next;
        } else {
            self.first = next;
        }

        if next != NIL {
            entries[next as usize].links_mut().prev = prev;
        } else {
            self.last = prev;
        }

        let links = entries[idx as usize].links_mut();
        links.prev = NIL;
        links.next = NIL;
    }

    /// Pop from front. O(1).
    fn pop_front<T: WheelEntry>(&mut self, entries: &mut [T]) -> Option<u32> {
        if self.first == NIL {
            return None;
        }

        let idx = self.first;
        let next = entries[idx as usize].links().next;

        self.first = next;
        if next != NIL {
            entries[next as usize].links_mut().prev = NIL;
        } else {
            self.last = NIL;
        }

        let links = entries[idx as usize].links_mut();
        links.prev = NIL;
        links.next = NIL;

        Some(idx)
    }
}

pub(crate) const DEFAULT_LEVELS: usize = 4;
pub(crate) const DEFAULT_SLOTS: usize = 32;
/// The furthest a deadline may be ahead of the wheel's current tick.
pub(crate) const MAX_DEADLINE_DISTANCE: u64 = (1 << 20) - (1 << 15);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum WheelPosition {
    #[default]
    Unlinked,
    Linked {
        level: u8,
        slot: u8,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InsertOutcome {
    Due,
    Linked,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TimeRegressed {
    pub(crate) current: u64,
    pub(crate) supplied: u64,
}

#[derive(Debug)]
pub(crate) struct TimerWheel {
    levels: [[ListHead; DEFAULT_SLOTS]; DEFAULT_LEVELS],
    pending: [u32; DEFAULT_LEVELS],
    current_tick: u64,
    linked_count: usize,
}

impl Default for TimerWheel {
    fn default() -> Self {
        Self::new(0)
    }
}

impl TimerWheel {
    pub(crate) const fn new(initial_tick: u64) -> Self {
        Self {
            levels: [[ListHead::new(); DEFAULT_SLOTS]; DEFAULT_LEVELS],
            pending: [0; DEFAULT_LEVELS],
            current_tick: initial_tick,
            linked_count: 0,
        }
    }

    pub(crate) const fn current_tick(&self) -> u64 {
        self.current_tick
    }

    #[cfg(test)]
    pub(crate) fn has_pending(&self) -> bool {
        self.linked_count != 0
    }

    pub(crate) fn insert<T: WheelEntry>(&mut self, entries: &mut [T], idx: u32) -> InsertOutcome {
        assert!(idx != NIL, "invalid timer index");
        assert!(
            matches!(
                entries[idx as usize].wheel_position(),
                WheelPosition::Unlinked
            ),
            "timer is already linked"
        );
        let deadline = entries[idx as usize].deadline();
        if deadline <= self.current_tick {
            return InsertOutcome::Due;
        }
        let distance = deadline - self.current_tick;
        assert!(
            distance < MAX_DEADLINE_DISTANCE,
            "deadline tick {deadline}, current tick {}: distance {distance} ms must be below bound {MAX_DEADLINE_DISTANCE} ms",
            self.current_tick
        );
        let (level, slot) = Self::place(self.current_tick, deadline);
        self.link(entries, idx, level, slot);
        self.linked_count += 1;
        InsertOutcome::Linked
    }

    pub(crate) fn remove<T: WheelEntry>(&mut self, entries: &mut [T], idx: u32) -> bool {
        assert!(idx != NIL, "invalid timer index");
        let WheelPosition::Linked { level, slot } = entries[idx as usize].wheel_position() else {
            return false;
        };
        let (level, slot) = (level as usize, slot as usize);
        assert!(
            level < DEFAULT_LEVELS && slot < DEFAULT_SLOTS,
            "invalid wheel position"
        );
        self.levels[level][slot].remove(entries, idx);
        entries[idx as usize].set_wheel_position(WheelPosition::Unlinked);
        self.linked_count -= 1;
        if self.levels[level][slot].is_empty() {
            self.pending[level] &= !(1 << slot);
        }
        true
    }

    pub(crate) fn advance_to<T: WheelEntry>(
        &mut self,
        entries: &mut [T],
        now_tick: u64,
        expired: &mut Vec<u32>,
    ) -> Result<(), TimeRegressed> {
        if now_tick < self.current_tick {
            return Err(TimeRegressed {
                current: self.current_tick,
                supplied: now_tick,
            });
        }
        if now_tick == self.current_tick {
            return Ok(());
        }
        expired.reserve(self.linked_count);
        loop {
            let Some(boundary) = self.next_boundary() else {
                self.current_tick = now_tick;
                return Ok(());
            };
            if boundary > now_tick {
                self.current_tick = now_tick;
                return Ok(());
            }
            self.current_tick = boundary;
            for level in (0..DEFAULT_LEVELS).rev() {
                let shift = 5 * level;
                let width = 1u64 << shift;
                if boundary & (width - 1) != 0 {
                    continue;
                }
                let slot = ((boundary >> shift) & 31) as usize;
                if self.pending[level] & (1 << slot) == 0 {
                    continue;
                }
                let mut detached =
                    core::mem::replace(&mut self.levels[level][slot], ListHead::new());
                self.pending[level] &= !(1 << slot);
                while let Some(idx) = detached.pop_front(entries) {
                    entries[idx as usize].set_wheel_position(WheelPosition::Unlinked);
                    let deadline = entries[idx as usize].deadline();
                    if deadline <= boundary {
                        assert!(deadline == boundary, "timer passed its deadline");
                        self.linked_count -= 1;
                        expired.push(idx);
                    } else {
                        let (new_level, new_slot) = Self::place(boundary, deadline);
                        assert!(new_level < level, "cascade did not descend");
                        self.link(entries, idx, new_level, new_slot);
                    }
                }
            }
        }
    }

    fn link<T: WheelEntry>(&mut self, entries: &mut [T], idx: u32, level: usize, slot: usize) {
        entries[idx as usize].set_wheel_position(WheelPosition::Linked {
            level: level as u8,
            slot: slot as u8,
        });
        self.levels[level][slot].push_back(entries, idx);
        self.pending[level] |= 1 << slot;
    }

    fn place(current: u64, deadline: u64) -> (usize, usize) {
        let bit = 63 - (current ^ deadline).leading_zeros();
        let level = ((bit / 5) as usize).min(3);
        (level, ((deadline >> (5 * level)) & 31) as usize)
    }

    pub(crate) fn next_boundary(&self) -> Option<u64> {
        let mut next = None;
        for level in 0..DEFAULT_LEVELS {
            let pending = self.pending[level];
            if pending == 0 {
                continue;
            }
            let shift = 5 * level;
            let digit = ((self.current_tick >> shift) & 31) as u32;
            let above = if digit == 31 {
                0
            } else {
                u32::MAX << (digit + 1)
            };
            let boundary = if level == 3 {
                assert!(
                    pending & (1 << digit) == 0,
                    "occupied top-level bucket has current digit"
                );
                let ahead = pending & above;
                let slot = if ahead != 0 {
                    ahead.trailing_zeros()
                } else {
                    pending.trailing_zeros()
                };
                let boundary = ((self.current_tick >> 20) << 20)
                    | (u64::from(slot) << 15);
                if slot < digit {
                    boundary + (1 << 20)
                } else {
                    boundary
                }
            } else {
                assert!(
                    pending & !above == 0,
                    "occupied bucket is not ahead of current time"
                );
                let slot = pending.trailing_zeros();
                let prefix = (self.current_tick >> (shift + 5)) << (shift + 5);
                prefix | (u64::from(slot) << shift)
            };
            assert!(
                boundary > self.current_tick,
                "bucket boundary is not future"
            );
            next = Some(next.map_or(boundary, |previous: u64| previous.min(boundary)));
        }
        next
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default, Clone)]
    struct TestTimer {
        links: IntrusiveLinks,
        deadline: u64,
        position: WheelPosition,
    }

    impl WheelEntry for TestTimer {
        fn links(&self) -> &IntrusiveLinks {
            &self.links
        }
        fn links_mut(&mut self) -> &mut IntrusiveLinks {
            &mut self.links
        }
        fn deadline(&self) -> u64 {
            self.deadline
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
                links: IntrusiveLinks::new(),
                deadline: d,
                position: WheelPosition::Unlinked,
            })
            .collect()
    }

    #[test]
    fn test_expire_single() {
        let mut timers = make_timers(&[3]);
        let mut wheel: TimerWheel = TimerWheel::new(0);

        assert_eq!(wheel.insert(&mut timers, 0), InsertOutcome::Linked);

        let mut expired = Vec::new();
        wheel.advance_to(&mut timers, 5, &mut expired).unwrap();

        assert_eq!(expired, vec![0]);
        assert!(!wheel.has_pending());
    }

    #[test]
    fn test_expire_order() {
        let mut timers = make_timers(&[10, 5, 15, 3, 20]);
        let mut wheel: TimerWheel = TimerWheel::new(0);

        for i in 0..5 {
            assert_eq!(wheel.insert(&mut timers, i), InsertOutcome::Linked);
        }

        let mut expired = Vec::new();
        wheel.advance_to(&mut timers, 25, &mut expired).unwrap();

        // Should expire in deadline order: 3, 5, 10, 15, 20
        let deadlines: Vec<_> = expired
            .iter()
            .map(|&i| timers[i as usize].deadline)
            .collect();
        assert_eq!(deadlines, vec![3, 5, 10, 15, 20]);
    }

    #[test]
    fn test_remove_before_expire() {
        let mut timers = make_timers(&[10, 20]);
        let mut wheel: TimerWheel = TimerWheel::new(0);

        assert_eq!(wheel.insert(&mut timers, 0), InsertOutcome::Linked);
        assert_eq!(wheel.insert(&mut timers, 1), InsertOutcome::Linked);

        // Remove the first one
        wheel.remove(&mut timers, 0);

        let mut expired = Vec::new();
        wheel.advance_to(&mut timers, 25, &mut expired).unwrap();

        assert_eq!(expired, vec![1]);
    }

    #[test]
    fn test_advance_partial() {
        let mut timers = make_timers(&[5, 15, 25]);
        let mut wheel: TimerWheel = TimerWheel::new(0);

        for i in 0..3 {
            assert_eq!(wheel.insert(&mut timers, i), InsertOutcome::Linked);
        }

        let mut expired1 = Vec::new();
        wheel.advance_to(&mut timers, 10, &mut expired1).unwrap();
        assert_eq!(expired1, vec![0]);

        let mut expired2 = Vec::new();
        wheel.advance_to(&mut timers, 20, &mut expired2).unwrap();
        assert_eq!(expired2, vec![1]);

        let mut expired3 = Vec::new();
        wheel.advance_to(&mut timers, 30, &mut expired3).unwrap();
        assert_eq!(expired3, vec![2]);
    }

}

#[cfg(test)]
mod model_tests {
    use super::*;

    struct Entry {
        links: IntrusiveLinks,
        deadline: u64,
        position: WheelPosition,
    }

    impl WheelEntry for Entry {
        fn links(&self) -> &IntrusiveLinks {
            &self.links
        }
        fn links_mut(&mut self) -> &mut IntrusiveLinks {
            &mut self.links
        }
        fn deadline(&self) -> u64 {
            self.deadline
        }
        fn wheel_position(&self) -> WheelPosition {
            self.position
        }
        fn set_wheel_position(&mut self, position: WheelPosition) {
            self.position = position;
        }
    }

    fn entries(count: usize) -> Vec<Entry> {
        (0..count)
            .map(|_| Entry {
                links: IntrusiveLinks::new(),
                deadline: 0,
                position: WheelPosition::Unlinked,
            })
            .collect()
    }

    fn random(state: &mut u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    }

    fn deadline(state: &mut u64, now: u64) -> u64 {
        match random(state) % 4 {
            0 => now,
            1 => now.saturating_add(1 + random(state) % 4096),
            2 => now.saturating_add(random(state) % MAX_DEADLINE_DISTANCE),
            _ => {
                let power = 1u64 << (random(state) % 20);
                let distance = if random(state) & 1 == 0 {
                    power - 1
                } else {
                    power + 1
                };
                now.saturating_add(distance)
            }
        }
    }

    fn check(wheel: &TimerWheel, entries: &[Entry], live: &[Option<u64>], now: u64) {
        assert_eq!(wheel.current_tick(), now);
        let count = live.iter().filter(|deadline| deadline.is_some()).count();
        assert_eq!(wheel.linked_count, count);
        assert_eq!(wheel.has_pending(), count != 0);

        let mut seen = vec![false; entries.len()];
        for (level, buckets) in wheel.levels.iter().enumerate() {
            let mut pending = 0;
            for (slot, bucket) in buckets.iter().enumerate() {
                let mut previous = NIL;
                let mut index = bucket.first;
                while index != NIL {
                    let i = index as usize;
                    assert!(i < entries.len());
                    assert!(!seen[i]);
                    seen[i] = true;
                    assert_eq!(entries[i].links().prev, previous);
                    assert_eq!(
                        entries[i].wheel_position(),
                        WheelPosition::Linked {
                            level: level as u8,
                            slot: slot as u8,
                        }
                    );
                    previous = index;
                    index = entries[i].links().next;
                }
                assert_eq!(bucket.last, previous);
                if bucket.first != NIL {
                    pending |= 1 << slot;
                }
            }
            assert_eq!(wheel.pending[level], pending);
        }
        for (i, entry) in entries.iter().enumerate() {
            assert_eq!(seen[i], live[i].is_some());
            if !seen[i] {
                assert_eq!(entry.wheel_position(), WheelPosition::Unlinked);
                assert_eq!(entry.links().prev, NIL);
                assert_eq!(entry.links().next, NIL);
            }
        }
    }

    fn insert(
        wheel: &mut TimerWheel,
        entries: &mut [Entry],
        live: &mut [Option<u64>],
        now: u64,
        index: usize,
    ) {
        assert!(live[index].is_none());
        assert_eq!(entries[index].wheel_position(), WheelPosition::Unlinked);
        let deadline = entries[index].deadline;
        let result = wheel.insert(entries, index as u32);
        if deadline <= now {
            assert_eq!(result, InsertOutcome::Due);
        } else {
            assert_eq!(result, InsertOutcome::Linked);
            live[index] = Some(deadline);
        }
        check(wheel, entries, live, now);
    }

    fn advance(
        wheel: &mut TimerWheel,
        entries: &mut [Entry],
        live: &mut [Option<u64>],
        now: &mut u64,
        supplied: u64,
    ) -> Vec<u32> {
        if supplied < *now {
            let before = live.to_vec();
            let mut output = vec![u32::MAX - 1];
            let before_output = output.clone();
            assert_eq!(
                wheel.advance_to(entries, supplied, &mut output),
                Err(TimeRegressed {
                    current: *now,
                    supplied,
                })
            );
            assert_eq!(output, before_output);
            assert_eq!(live, before.as_slice());
            check(wheel, entries, live, *now);
            return Vec::new();
        }

        let mut expected: Vec<u32> = live
            .iter()
            .enumerate()
            .filter_map(|(i, deadline)| {
                deadline
                    .filter(|deadline| *deadline <= supplied)
                    .map(|_| i as u32)
            })
            .collect();
        let mut actual = Vec::new();
        assert_eq!(wheel.advance_to(entries, supplied, &mut actual), Ok(()));
        expected.sort_unstable();
        actual.sort_unstable();
        assert_eq!(actual, expected);
        for index in expected {
            live[index as usize] = None;
        }
        *now = supplied;
        check(wheel, entries, live, *now);
        actual
    }

    fn run(initial: u64, seed: u64) {
        const BOUNDARIES: [u64; 12] = [
            0,
            1,
            31,
            32,
            1023,
            1024,
            32767,
            32768,
            65535,
            65536,
            MAX_DEADLINE_DISTANCE - 2,
            MAX_DEADLINE_DISTANCE - 1,
        ];
        let mut deadlines: Vec<_> = BOUNDARIES
            .into_iter()
            .map(|distance| initial.saturating_add(distance))
            .collect();
        deadlines.extend([
            initial.saturating_sub(1),
            initial,
            initial.saturating_add(1),
        ]);
        deadlines.sort_unstable();
        deadlines.dedup();

        let mut wheel = TimerWheel::new(initial);
        let mut entries = entries(64);
        let mut live = vec![None; entries.len()];
        let mut now = initial;
        let mut rng = seed;
        for (i, value) in deadlines.iter().copied().enumerate() {
            entries[i].deadline = value;
            insert(&mut wheel, &mut entries, &mut live, now, i);
        }

        let reused = deadlines.len();
        entries[reused].deadline = now.checked_add(1).expect("start is below MAX");
        insert(&mut wheel, &mut entries, &mut live, now, reused);
        assert!(wheel.remove(&mut entries, reused as u32));
        live[reused] = None;
        check(&wheel, &entries, &live, now);
        assert!(!wheel.remove(&mut entries, reused as u32));
        check(&wheel, &entries, &live, now);
        entries[reused].deadline = now.checked_add(2).expect("start is below MAX");
        insert(&mut wheel, &mut entries, &mut live, now, reused);

        for _ in 0..768 {
            let choice = random(&mut rng) % 7;
            let i = random(&mut rng) as usize % entries.len();
            match choice {
                0 | 1 if live[i].is_none() => {
                    entries[i].deadline = deadline(&mut rng, now);
                    insert(&mut wheel, &mut entries, &mut live, now, i);
                }
                2 => {
                    assert_eq!(wheel.remove(&mut entries, i as u32), live[i].is_some());
                    live[i] = None;
                    check(&wheel, &entries, &live, now);
                }
                3 if live[i].is_none() => {
                    assert_eq!(entries[i].wheel_position(), WheelPosition::Unlinked);
                    entries[i].deadline = deadline(&mut rng, now);
                }
                4 => {
                    let supplied = now;
                    advance(&mut wheel, &mut entries, &mut live, &mut now, supplied);
                }
                5 if now > 0 => {
                    let supplied = now - 1;
                    advance(&mut wheel, &mut entries, &mut live, &mut now, supplied);
                }
                _ => {
                    let target = now
                        .saturating_add(1 + random(&mut rng) % 4096)
                        .min(u64::MAX - 1);
                    advance(&mut wheel, &mut entries, &mut live, &mut now, target);
                }
            }
            check(&wheel, &entries, &live, now);
        }

        let first_boundary = now;
        for target in deadlines
            .into_iter()
            .filter(|target| *target >= first_boundary)
        {
            let expired = advance(&mut wheel, &mut entries, &mut live, &mut now, target);
            for i in expired {
                let i = i as usize;
                if now < u64::MAX {
                    entries[i].deadline = now.checked_add(1).expect("now is below MAX");
                    insert(&mut wheel, &mut entries, &mut live, now, i);
                }
            }
            check(&wheel, &entries, &live, now);
        }
        advance(&mut wheel, &mut entries, &mut live, &mut now, u64::MAX);
    }

    #[test]
    fn seeded_timer_wheel_matches_independent_deadline_scan() {
        for initial in [0, 31, (1 << 20) - 3, (1 << 40) - 3, u64::MAX - (1 << 21)] {
            for seed in [0x5eed, 0xc0ffee, 0x7f4a_7c15_9e37_79b9] {
                run(initial, seed);
            }
        }
    }
}
