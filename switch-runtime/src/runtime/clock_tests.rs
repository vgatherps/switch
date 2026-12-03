use super::*;
use crate::timer_registration::Token;
use std::cell::RefCell;

fn report(polled: usize, live: usize) -> PollReport {
    PollReport {
        tasks_polled: polled,
        live_tasks: live,
    }
}
struct TimedTask {
    root: *mut Executor,
    deadline: u64,
    registrations: usize,
    tokens: Rc<RefCell<Vec<Token>>>,
    polls: Rc<Cell<usize>>,
    drops: Rc<Cell<usize>>,
}
impl TimedTask {
    fn new(runtime: &Runtime, deadline: u64, registrations: usize) -> Self {
        Self {
            root: core(runtime),
            deadline,
            registrations,
            tokens: Rc::new(RefCell::new(Vec::new())),
            polls: Rc::new(Cell::new(0)),
            drops: Rc::new(Cell::new(0)),
        }
    }
}
impl Future for TimedTask {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.polls.set(self.polls.get() + 1);
        let header = unsafe { (*self.root).current };
        assert_eq!(cx.waker().data(), header.cast());
        unsafe {
            if (*self.root).timers.current_tick() >= self.deadline {
                return Poll::Ready(());
            }
            if self.tokens.borrow().is_empty() {
                for _ in 0..self.registrations {
                    let token = (*self.root).timers.register(header, self.deadline).unwrap();
                    self.tokens.borrow_mut().push(token);
                }
            }
        }
        Poll::Pending
    }
}
impl Drop for TimedTask {
    fn drop(&mut self) {
        self.drops.set(self.drops.get() + 1);
    }
}

#[test]
fn initial_equal_repeated_and_full_range_ticks_leave_empty_runtime_idle() {
    for tick in [0, 123, u64::MAX] {
        let mut runtime = Runtime::new(tick);
        for now in [tick, tick, u64::MAX, u64::MAX] {
            let r = runtime.poll(now).unwrap();
            assert_eq!(r, PollReport::default());
        }
    }
}

#[test]
fn regressed_time_preserves_clock_timer_and_task_state() {
    let mut runtime = Runtime::new(100);
    let task = TimedTask::new(&runtime, 110, 2);
    let polls = task.polls.clone();
    let drops = task.drops.clone();
    #[switch_runtime::task]
    fn timed(task: TimedTask) -> impl Future<Output = ()> {
        task
    }
    runtime.spawner().spawn(timed(task)).unwrap();
    assert_eq!(runtime.poll(100).unwrap(), report(1, 1));
    for now in [99, 0] {
        assert_eq!(
            runtime.poll(now),
            Err(RuntimeError::TimeRegressed {
                current: 100,
                supplied: now
            })
        );
        assert_eq!(unsafe { (*core(&runtime)).timers.current_tick() }, 100);
        assert_eq!((polls.get(), drops.get()), (1, 0));
    }
    assert_eq!(runtime.poll(100).unwrap(), report(0, 1));
    assert_eq!(runtime.poll(110).unwrap(), report(1, 0));
    assert_eq!((polls.get(), drops.get()), (2, 1));
}

#[test]
fn spawned_task_and_selfwake_run_in_the_next_round_of_the_same_poll() {
    struct Parent {
        spawner: Spawner,
        step: usize,
        ran: Rc<Cell<usize>>,
    }
    impl Future for Parent {
        type Output = ();
        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            if self.step == 0 {
                self.step = 1;
                self.spawner.spawn(count_task(self.ran.clone())).unwrap();
                cx.waker().wake_by_ref();
                cx.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        }
    }
    let mut runtime = Runtime::new(7);
    let spawner = runtime.spawner();
    let ran = Rc::new(Cell::new(0));
    let parent = Parent {
        spawner: spawner.clone(),
        step: 0,
        ran: ran.clone(),
    };
    #[switch_runtime::task]
    fn parent_task(task: Parent) -> impl Future<Output = ()> {
        task
    }
    spawner.spawn(parent_task(parent)).unwrap();
    // Round one polls the parent; round two the child and the parent's one claim.
    assert_eq!(runtime.poll(7).unwrap(), report(3, 0));
    assert_eq!(ran.get(), 1);
    assert_eq!(runtime.poll(7).unwrap(), report(0, 0));
}

#[test]
fn closed_runtime_reports_closed_for_regressed_and_equal_ticks() {
    let mut runtime = Runtime::new(u64::MAX);
    runtime.shutdown();
    for now in [0, u64::MAX] {
        assert_eq!(runtime.poll(now), Err(RuntimeError::Closed));
    }
}

#[test]
fn advancing_ns_polls_with_zero_and_distant_sleep_return_idle_until_deadline() {
    let start = 1_000_000_000u64;
    let mut runtime = Runtime::new(start);
    for step in 1..=256u64 {
        assert_eq!(runtime.poll(start + step).unwrap(), report(0, 0));
    }

    let deadline = start + 10_000_000_000;
    let spawner = runtime.spawner();
    let done = Rc::new(Cell::new(false));
    #[switch_runtime::task]
    async fn wait_until(spawner: Spawner, deadline: u64, done: Rc<Cell<bool>>) {
        spawner.sleep_until(deadline).unwrap().await.unwrap();
        done.set(true);
    }
    spawner
        .spawn(wait_until(spawner.clone(), deadline, done.clone()))
        .unwrap();
    assert_eq!(runtime.poll(start + 256).unwrap(), report(1, 1));
    for step in 257..=512u64 {
        assert_eq!(runtime.poll(start + step).unwrap(), report(0, 1));
    }
    assert!(!done.get());
    assert_eq!(runtime.poll(deadline - 1).unwrap(), report(0, 1));
    assert!(!done.get());
    assert_eq!(runtime.poll(deadline).unwrap(), report(1, 0));
    assert!(done.get());
}
