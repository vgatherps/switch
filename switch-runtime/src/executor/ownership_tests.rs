use super::*;
use crate::runtime::{Runtime, RuntimeError, core};
use crate::task::header::{LIVE, QUEUED, TAKEN};
use std::cell::{Cell, RefCell};
use std::panic::{AssertUnwindSafe, catch_unwind, panic_any};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

#[path = "waker_tests.rs"]
mod waker_tests;

/// More tasks than a fresh wake queue holds, so the queues grow mid-pass.
const MANY: usize = 192;

/// A runtime driven through `Runtime::poll`, and its executor for ownership checks.
struct Owner(*mut Executor, RefCell<Runtime>);

impl Owner {
    fn new() -> Self {
        let runtime = Runtime::new(0);
        Self(core(&runtime), RefCell::new(runtime))
    }
    fn spawn<T: Task>(&self, token: SpawnToken<T>) {
        unsafe { Executor::spawn(self.0, token, None) };
    }
    /// The most recently spawned task (spawn pushes onto `incoming`).
    fn last(&self) -> *const TaskHeader {
        unsafe { *(*self.0).incoming.last().expect("no queued task") }
    }
    /// One `Runtime::poll`; the tasks it polled.
    fn poll(&self) -> Result<usize, RuntimeError> {
        self.1.borrow_mut().poll(0).map(|report| report.tasks_polled)
    }
    /// Live tasks, and slots in use (a finished task's slot until its queue entry drains).
    fn counts(&self) -> (usize, usize) {
        unsafe { ((*self.0).task_count, slots_in_use(self.0)) }
    }
    fn cleanup(&self) {
        unsafe { Executor::cleanup(self.0) }
    }
}

/// Slots holding a future or a queue entry: flags are 0 exactly when a slot is free or reserved.
unsafe fn slots_in_use(executor: *mut Executor) -> usize {
    unsafe {
        Executor::slots(executor)
            .filter(|&header| TaskHeader::get_flags(header) != 0)
            .count()
    }
}

/// Task state flags, without the slot-in-use bit.
fn flags(task: *const TaskHeader) -> u8 {
    unsafe { TaskHeader::get_flags(task) & !TAKEN }
}

/// Owner-thread wake of a task by reference (as timer expiry does).
fn wake(task: *const TaskHeader) {
    unsafe { Executor::wake(task) }
}

#[switch_runtime::task]
async fn empty() {}

#[switch_runtime::task]
async fn count_task(count: Rc<Cell<usize>>) {
    count.set(count.get() + 1);
}

#[switch_runtime::task]
fn probe(task: Probe) -> impl Future<Output = ()> {
    task
}

struct Probe {
    polls: Rc<Cell<usize>>,
    drops: Rc<Cell<usize>>,
    wakes: usize,
    pending: bool,
    panic_poll: bool,
    wake_drop: bool,
    turn: bool,
    waker: Option<Waker>,
}
impl Probe {
    fn new() -> Self {
        Self {
            polls: Rc::new(Cell::new(0)),
            drops: Rc::new(Cell::new(0)),
            wakes: 0,
            pending: false,
            panic_poll: false,
            wake_drop: false,
            turn: false,
            waker: None,
        }
    }
}
impl Future for Probe {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.polls.set(self.polls.get() + 1);
        self.waker = Some(cx.waker().clone());
        for _ in 0..self.wakes {
            cx.waker().wake_by_ref();
        }
        if self.turn {
            request_turn();
        }
        if self.panic_poll {
            panic_any(1234usize);
        }
        if self.pending {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }
}
impl Drop for Probe {
    fn drop(&mut self) {
        self.drops.set(self.drops.get() + 1);
        if self.wake_drop
            && let Some(waker) = &self.waker
        {
            waker.wake_by_ref();
        }
    }
}

#[test]
fn self_wake_ready_retains_header_until_claim_drains() {
    let owner = Owner::new();
    let mut task = Probe::new();
    task.wakes = 3;
    task.turn = true;
    let polls = task.polls.clone();
    let drops = task.drops.clone();
    owner.spawn(probe(task));
    assert_eq!(owner.poll(), Ok(1));
    assert_eq!(owner.counts(), (0, 1));
    assert_eq!((polls.get(), drops.get()), (1, 1));
    assert_eq!(owner.poll(), Ok(0));
    assert_eq!(owner.counts(), (0, 0));
    assert_eq!((polls.get(), drops.get()), (1, 1));
}

#[test]
fn idle_future_remains_owned_until_cleanup() {
    let owner = Owner::new();
    let mut task = Probe::new();
    task.pending = true;
    let drops = task.drops.clone();
    owner.spawn(probe(task));
    assert_eq!(owner.poll(), Ok(1));
    assert_eq!(owner.counts(), (1, 1));
    assert_eq!(owner.poll(), Ok(0));
    owner.cleanup();
    owner.cleanup();
    assert_eq!(owner.counts(), (0, 0));
    assert_eq!(drops.get(), 1);
}

#[test]
fn nested_spawns_run_in_the_next_round_not_the_current_one() {
    let owner = Owner::new();
    let ptr = owner.0;
    let inner = Rc::new(Cell::new(0));
    #[switch_runtime::task]
    async fn spawn_many(ptr: *mut Executor, inner: Rc<Cell<usize>>) {
        for _ in 0..MANY {
            unsafe {
                Executor::spawn(ptr, count_task(inner.clone()), None);
            }
        }
    }
    #[switch_runtime::task]
    async fn observe(inner: Rc<Cell<usize>>, seen: Rc<Cell<Option<usize>>>) {
        seen.set(Some(inner.get()));
    }
    let seen = Rc::new(Cell::new(None));
    owner.spawn(spawn_many(ptr, inner.clone()));
    owner.spawn(observe(inner.clone(), seen.clone()));
    assert_eq!(owner.poll(), Ok(2 + MANY));
    assert_eq!(seen.get(), Some(0));
    assert_eq!(inner.get(), MANY);
    assert_eq!(owner.counts(), (0, 0));
}

#[test]
fn ready_destructor_wake_is_terminal_noop() {
    let owner = Owner::new();
    let mut task = Probe::new();
    task.wake_drop = true;
    let drops = task.drops.clone();
    owner.spawn(probe(task));
    assert_eq!(owner.poll(), Ok(1));
    assert_eq!(owner.counts(), (0, 0));
    assert_eq!(owner.poll(), Ok(0));
    assert_eq!(drops.get(), 1);
}

#[test]
fn waking_another_current_round_task_does_not_add_a_next_round_claim() {
    let owner = Owner::new();
    #[switch_runtime::task]
    async fn wake_target(target: Rc<Cell<Option<*const TaskHeader>>>) {
        wake(target.get().unwrap());
    }
    let target = Rc::new(Cell::new(None));
    owner.spawn(wake_target(target.clone()));
    let mut task = Probe::new();
    task.pending = true;
    let polls = task.polls.clone();
    let drops = task.drops.clone();
    owner.spawn(probe(task));
    target.set(Some(owner.last()));
    assert_eq!(owner.poll(), Ok(2));
    assert_eq!(polls.get(), 1);
    assert_eq!(owner.counts(), (1, 1));
    assert_eq!(owner.poll(), Ok(0));
    assert_eq!(polls.get(), 1);
    assert_eq!(flags(target.get().unwrap()), LIVE);
    owner.cleanup();
    assert_eq!(drops.get(), 1);
}

#[test]
fn middle_round_panic_allows_only_cleanup_with_exact_drops() {
    for preceding_self_wake in [false, true] {
        let owner = Owner::new();
        let mut preceding = Probe::new();
        preceding.wakes = usize::from(preceding_self_wake);
        let preceding_polls = preceding.polls.clone();
        let preceding_drops = preceding.drops.clone();
        let mut interrupted = Probe::new();
        interrupted.wakes = 1;
        interrupted.panic_poll = true;
        let interrupted_polls = interrupted.polls.clone();
        let interrupted_drops = interrupted.drops.clone();
        let unprocessed = [Probe::new(), Probe::new()];
        let unprocessed_polls = unprocessed.each_ref().map(|task| task.polls.clone());
        let unprocessed_drops = unprocessed.each_ref().map(|task| task.drops.clone());
        owner.spawn(probe(preceding));
        owner.spawn(probe(interrupted));
        for task in unprocessed {
            owner.spawn(probe(task));
        }
        let payload = catch_unwind(AssertUnwindSafe(|| owner.poll())).unwrap_err();
        assert_eq!(payload.downcast_ref::<usize>(), Some(&1234));
        assert_eq!((preceding_polls.get(), preceding_drops.get()), (1, 1));
        assert_eq!((interrupted_polls.get(), interrupted_drops.get()), (1, 0));
        assert_eq!(unprocessed_polls.each_ref().map(|c| c.get()), [0, 0]);
        assert_eq!(unprocessed_drops.each_ref().map(|c| c.get()), [0, 0]);
        assert_eq!(owner.counts(), (2, 3 + usize::from(preceding_self_wake)));
        assert_eq!(owner.poll(), Err(RuntimeError::Panicked));
        assert!(catch_unwind(AssertUnwindSafe(|| owner.spawn(empty()))).is_err());
        owner.cleanup();
        owner.cleanup();
        assert_eq!(owner.counts(), (0, 0));
        assert_eq!((preceding_polls.get(), preceding_drops.get()), (1, 1));
        assert_eq!((interrupted_polls.get(), interrupted_drops.get()), (1, 1));
        assert_eq!(unprocessed_polls.each_ref().map(|c| c.get()), [0, 0]);
        assert_eq!(unprocessed_drops.each_ref().map(|c| c.get()), [1, 1]);
    }
}

#[test]
fn active_selfwake_and_cross_task_wakes_keep_round_order_and_claims() {
    struct Ordered {
        id: usize,
        targets: Rc<[Cell<Option<*const TaskHeader>>; 3]>,
        trace: Rc<RefCell<Vec<usize>>>,
        drops: Rc<[Cell<usize>; 3]>,
        first_poll: bool,
    }
    impl Future for Ordered {
        type Output = ();
        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            self.trace.borrow_mut().push(self.id);
            if !self.first_poll {
                return Poll::Ready(());
            }
            self.first_poll = false;
            if self.id == 0 || self.id == 2 {
                for _ in 0..8 {
                    cx.waker().wake_by_ref();
                    wake(self.targets[1].get().unwrap());
                }
            }
            if self.id == 2 {
                for _ in 0..8 {
                    wake(self.targets[0].get().unwrap());
                }
                request_turn();
            }
            Poll::Pending
        }
    }
    impl Drop for Ordered {
        fn drop(&mut self) {
            self.drops[self.id].set(self.drops[self.id].get() + 1);
        }
    }
    #[switch_runtime::task]
    fn ordered(task: Ordered) -> impl Future<Output = ()> {
        task
    }
    let owner = Owner::new();
    let targets = Rc::new(std::array::from_fn(|_| Cell::new(None)));
    let trace = Rc::new(RefCell::new(Vec::new()));
    let drops = Rc::new(std::array::from_fn(|_| Cell::new(0)));
    for id in 0..3 {
        owner.spawn(ordered(Ordered {
            id,
            targets: targets.clone(),
            trace: trace.clone(),
            drops: drops.clone(),
            first_poll: true,
        }));
        targets[id].set(Some(owner.last()));
    }
    assert_eq!(owner.poll(), Ok(3));
    assert_eq!(*trace.borrow(), [0, 1, 2]);
    assert_eq!(owner.counts(), (3, 3));
    for id in 0..3 {
        assert_eq!(flags(targets[id].get().unwrap()), LIVE | QUEUED);
    }
    assert_eq!(owner.poll(), Ok(3));
    assert_eq!(*trace.borrow(), [0, 1, 2, 0, 2, 1]);
    assert_eq!(owner.counts(), (0, 0));
    assert_eq!(owner.poll(), Ok(0));
    assert_eq!(drops.each_ref().map(|count| count.get()), [1, 1, 1]);
}
