use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use switch_runtime::{PollReport, Runtime, RuntimeError, Sleep, SleepError, Spawner};

#[switch_runtime::task]
async fn sleep_then_set(spawner: Spawner, completed: Rc<Cell<bool>>) {
    spawner.sleep(10).unwrap().await.unwrap();
    completed.set(true);
}

#[switch_runtime::task]
async fn sleep_until_then_set(spawner: Spawner, completed: Rc<Cell<bool>>) {
    spawner.sleep_until(110).unwrap().await.unwrap();
    completed.set(true);
}

#[switch_runtime::task]
async fn yield_then_set_one(count: Rc<Cell<u32>>) {
    for _ in 0..3 {
        switch_runtime::yield_now().await;
    }
    count.set(1);
}

#[switch_runtime::task]
async fn log_around_yield(
    log: Rc<RefCell<Vec<&'static str>>>,
    start: &'static str,
    end: &'static str,
) {
    log.borrow_mut().push(start);
    switch_runtime::yield_now().await;
    log.borrow_mut().push(end);
}

#[test]
fn public_runtime_drives_sleeps_with_caller_ticks_and_rejects_overflow() {
    let mut runtime = Runtime::new(100);
    let spawner = runtime.spawner();
    let completed = Rc::new(Cell::new(false));

    spawner
        .spawn(sleep_then_set(spawner.clone(), completed.clone()))
        .unwrap();

    let first = runtime.poll(100).unwrap();
    assert_eq!((first.tasks_polled, first.live_tasks), (1, 1));
    assert!(!completed.get());
    assert_eq!(runtime.poll(100).unwrap().tasks_polled, 0);

    let expired = runtime.poll(110).unwrap();
    assert_eq!((expired.tasks_polled, expired.live_tasks), (1, 0));
    assert!(completed.get());

    let due_completed = Rc::new(Cell::new(false));
    spawner
        .spawn(sleep_until_then_set(spawner.clone(), due_completed.clone()))
        .unwrap();
    let due = runtime.poll(110).unwrap();
    assert_eq!((due.tasks_polled, due.live_tasks), (1, 0));
    assert!(due_completed.get());
    assert_eq!(
        spawner.sleep(u64::MAX).err(),
        Some(SleepError::DeadlineOverflow)
    );
}

#[test]
fn yield_and_interleaved_resume() {
    let mut runtime = Runtime::new(0);
    let spawner = runtime.spawner();
    let count = Rc::new(Cell::new(0));
    spawner.spawn(yield_then_set_one(count.clone())).unwrap();
    let mut polls = 0;
    loop {
        let report = runtime.poll(0).unwrap();
        polls += report.tasks_polled;
        if report.live_tasks == 0 {
            break;
        }
    }
    assert_eq!(polls, 4);
    assert_eq!(count.get(), 1);

    let log = Rc::new(RefCell::new(Vec::new()));
    spawner
        .spawn(log_around_yield(log.clone(), "A start", "A end"))
        .unwrap();
    spawner
        .spawn(log_around_yield(log.clone(), "B start", "B end"))
        .unwrap();
    while runtime.poll(0).unwrap().live_tasks != 0 {}
    assert_eq!(*log.borrow(), ["A start", "B start", "A end", "B end"]);
}

#[test]
fn duplicate_wakes_and_expiry_on_parked_sleep_drop_once() {
    struct ParkedSleep {
        sleep: Sleep,
        wake: Rc<RefCell<Option<Waker>>>,
        polls: Rc<Cell<usize>>,
        drops: Rc<Cell<usize>>,
    }
    impl Future for ParkedSleep {
        type Output = ();
        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            self.polls.set(self.polls.get() + 1);
            match Pin::new(&mut self.sleep).poll(cx) {
                Poll::Pending => {
                    if self.wake.borrow().is_none() {
                        *self.wake.borrow_mut() = Some(cx.waker().clone());
                    }
                    Poll::Pending
                }
                Poll::Ready(result) => {
                    self.wake.borrow_mut().take();
                    result.unwrap();
                    Poll::Ready(())
                }
            }
        }
    }
    impl Drop for ParkedSleep {
        fn drop(&mut self) {
            self.wake.borrow_mut().take();
            self.drops.set(self.drops.get() + 1);
        }
    }
    #[switch_runtime::task]
    fn parked_sleep(task: ParkedSleep) -> impl Future<Output = ()> {
        task
    }

    let mut runtime = Runtime::new(0);
    let spawner = runtime.spawner();
    let wake = Rc::new(RefCell::new(None));
    let polls = Rc::new(Cell::new(0));
    let drops = Rc::new(Cell::new(0));
    spawner
        .spawn(parked_sleep(ParkedSleep {
            sleep: spawner.sleep_until(10).unwrap(),
            wake: wake.clone(),
            polls: polls.clone(),
            drops: drops.clone(),
        }))
        .unwrap();
    let pending = PollReport {
        tasks_polled: 1,
        live_tasks: 1,
    };
    assert_eq!(runtime.poll(0).unwrap(), pending);
    let stored = wake.borrow().clone().unwrap();
    stored.wake_by_ref();
    stored.wake();
    assert_eq!(runtime.poll(0).unwrap(), pending);
    assert_eq!(
        runtime.poll(0).unwrap(),
        PollReport {
            tasks_polled: 0,
            live_tasks: 1
        }
    );
    assert_eq!(
        runtime.poll(10).unwrap(),
        PollReport {
            tasks_polled: 1,
            live_tasks: 0
        }
    );
    assert_eq!((polls.get(), drops.get()), (3, 1));
    runtime.shutdown();
    assert_eq!(drops.get(), 1);
}

#[test]
fn empty_long_jump_accepts_max_and_keeps_clock_on_regression() {
    let mut runtime = Runtime::new(17);
    let spawner = runtime.spawner();
    assert_eq!(runtime.poll(u64::MAX).unwrap(), PollReport::default());
    assert_eq!(
        spawner.sleep(1).err(),
        Some(SleepError::DeadlineOverflow)
    );
    assert_eq!(
        runtime.poll(u64::MAX - 1),
        Err(RuntimeError::TimeRegressed {
            current: u64::MAX,
            supplied: u64::MAX - 1
        })
    );
    let mut due = spawner.sleep(0).unwrap();
    assert_eq!(
        Pin::new(&mut due).poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Ok(()))
    );
    assert_eq!(runtime.poll(u64::MAX).unwrap(), PollReport::default());
}
