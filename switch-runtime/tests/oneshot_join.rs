//! `switch_runtime::oneshot` and `Spawner::spawn_join`, through real switch tasks.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::rc::Rc;

use switch_runtime::oneshot::{self, Canceled, Receiver};
use switch_runtime::{Runtime, RuntimeError};

type Slot<T> = Rc<RefCell<Option<T>>>;

fn slot<T>() -> Slot<T> {
    Rc::new(RefCell::new(None))
}

/// Awaits `future` and stores its output.
#[switch_runtime::task]
async fn store<F>(future: F, out: Slot<F::Output>)
where
    F: Future + 'static,
    F::Output: 'static,
{
    *out.borrow_mut() = Some(future.await);
}

/// Returns `value` once `gate` resolves (sent or canceled).
#[switch_runtime::task]
async fn gated<T: 'static>(gate: Receiver<()>, value: T) -> T {
    let _ = gate.await;
    value
}

/// Counts its drops.
struct Counted(Rc<Cell<u32>>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

fn run(runtime: &mut Runtime) {
    for _ in 0..4 {
        runtime.poll(0).unwrap();
    }
}

// ---- oneshot ----

#[test]
fn send_reaches_a_receiver_that_awaited_first() {
    let mut runtime = Runtime::new(0);
    let spawner = runtime.spawner();
    let (sender, receiver) = oneshot::channel();
    let out = slot();
    spawner.spawn(store(receiver, out.clone())).unwrap();
    run(&mut runtime);
    assert_eq!(*out.borrow(), None);
    assert_eq!(sender.send(7u32), Ok(()));
    run(&mut runtime);
    assert_eq!(*out.borrow(), Some(Ok(7)));
}

#[test]
fn receiver_awaited_after_send_is_ready() {
    let mut runtime = Runtime::new(0);
    let spawner = runtime.spawner();
    let (sender, receiver) = oneshot::channel();
    assert_eq!(sender.send(String::from("sent")), Ok(()));
    let out = slot();
    spawner.spawn(store(receiver, out.clone())).unwrap();
    runtime.poll(0).unwrap();
    assert_eq!(*out.borrow(), Some(Ok(String::from("sent"))));
}

#[test]
fn dropped_sender_cancels_the_receiver() {
    let mut runtime = Runtime::new(0);
    let spawner = runtime.spawner();
    let (waiting_sender, waiting) = oneshot::channel::<u32>();
    let (late_sender, late) = oneshot::channel::<u32>();
    let (waiting_out, late_out) = (slot(), slot());
    spawner.spawn(store(waiting, waiting_out.clone())).unwrap();
    run(&mut runtime);
    drop(waiting_sender);
    drop(late_sender);
    spawner.spawn(store(late, late_out.clone())).unwrap();
    run(&mut runtime);
    assert_eq!(*waiting_out.borrow(), Some(Err(Canceled)));
    assert_eq!(*late_out.borrow(), Some(Err(Canceled)));
}

#[test]
fn send_to_a_dropped_receiver_returns_the_value() {
    let (sender, receiver) = oneshot::channel();
    drop(receiver);
    assert_eq!(sender.send(5u8), Err(5));
}

/// Polls `receiver`, counting its polls, and stores the result.
#[switch_runtime::task]
async fn counts_polls(
    receiver: Receiver<u32>,
    polls: Rc<Cell<u32>>,
    out: Slot<Result<u32, Canceled>>,
) {
    let mut receiver = receiver;
    let result = std::future::poll_fn(|cx| {
        polls.set(polls.get() + 1);
        std::pin::Pin::new(&mut receiver).poll(cx)
    })
    .await;
    *out.borrow_mut() = Some(result);
}

#[test]
fn send_and_sender_drop_wake_the_parked_receiver_once() {
    for send in [true, false] {
        let mut runtime = Runtime::new(0);
        let (sender, receiver) = oneshot::channel();
        let (polls, out) = (Rc::new(Cell::new(0)), slot());
        runtime
            .spawner()
            .spawn(counts_polls(receiver, polls.clone(), out.clone()))
            .unwrap();
        runtime.poll(0).unwrap();
        assert_eq!(runtime.poll(0).unwrap().tasks_polled, 0);
        if send {
            sender.send(4).unwrap();
        } else {
            drop(sender);
        }
        assert_eq!(runtime.poll(0).unwrap().tasks_polled, 1);
        assert_eq!(runtime.poll(0).unwrap().tasks_polled, 0);
        assert_eq!(polls.get(), 2);
        let expected = if send { Ok(4) } else { Err(Canceled) };
        assert_eq!(*out.borrow(), Some(expected));
    }
}

#[test]
fn a_finished_channel_is_ready_for_any_poller() {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let (sender, mut sent) = oneshot::channel();
    sender.send(1u32).unwrap();
    let (sender, mut canceled) = oneshot::channel::<u32>();
    drop(sender);
    assert_eq!(
        std::pin::Pin::new(&mut sent).poll(&mut cx),
        std::task::Poll::Ready(Ok(1))
    );
    assert_eq!(
        std::pin::Pin::new(&mut canceled).poll(&mut cx),
        std::task::Poll::Ready(Err(Canceled))
    );
}

#[test]
fn an_untaken_value_drops_once_with_the_last_side() {
    let drops = Rc::new(Cell::new(0));
    let (sender, receiver) = oneshot::channel();
    assert!(sender.send(Counted(drops.clone())).is_ok());
    assert_eq!(drops.get(), 0);
    drop(receiver);
    assert_eq!(drops.get(), 1);
    // A taken value is the receiver's: the channel drops nothing more.
    let mut runtime = Runtime::new(0);
    let (sender, receiver) = oneshot::channel();
    let out = slot();
    runtime
        .spawner()
        .spawn(store(receiver, out.clone()))
        .unwrap();
    assert!(sender.send(Counted(drops.clone())).is_ok());
    runtime.poll(0).unwrap();
    assert_eq!(drops.get(), 1);
    drop(out.borrow_mut().take());
    assert_eq!(drops.get(), 2);
}

#[test]
fn a_sender_dropped_after_its_receiver_does_not_wake_the_slot() {
    /// Polls its receiver until `done`, then drops it and completes. Keeps its
    /// waker in `waker`.
    #[switch_runtime::task]
    fn waits(
        receiver: Receiver<u32>,
        done: Rc<Cell<bool>>,
        polls: Rc<Cell<u32>>,
        waker: Slot<std::task::Waker>,
    ) -> impl Future<Output = ()> {
        let mut receiver = Some(receiver);
        std::future::poll_fn(move |cx| {
            polls.set(polls.get() + 1);
            *waker.borrow_mut() = Some(cx.waker().clone());
            if done.get() {
                drop(receiver.take());
                return std::task::Poll::Ready(());
            }
            let held = receiver.as_mut().unwrap();
            assert!(std::pin::Pin::new(held).poll(cx).is_pending());
            std::task::Poll::Pending
        })
    }
    let mut runtime = Runtime::new(0);
    let spawner = runtime.spawner();
    let (old_sender, old_receiver) = oneshot::channel();
    let (done, old_polls, waker) = (Rc::new(Cell::new(false)), Rc::new(Cell::new(0)), slot());
    spawner
        .spawn(waits(
            old_receiver,
            done.clone(),
            old_polls.clone(),
            waker.clone(),
        ))
        .unwrap();
    runtime.poll(0).unwrap();
    // The receiver registered its task; the task then drops it and completes.
    done.set(true);
    waker.borrow_mut().take().unwrap().wake();
    runtime.poll(0).unwrap();
    assert_eq!(old_polls.get(), 2);
    // A newer task takes the old one's slot, the lowest free.
    let (_new_sender, new_receiver) = oneshot::channel();
    let new_polls = Rc::new(Cell::new(0));
    spawner
        .spawn(waits(
            new_receiver,
            Rc::new(Cell::new(false)),
            new_polls.clone(),
            slot(),
        ))
        .unwrap();
    runtime.poll(0).unwrap();
    assert_eq!(new_polls.get(), 1);
    drop(old_sender);
    assert_eq!(runtime.poll(0).unwrap().tasks_polled, 0);
    assert_eq!(new_polls.get(), 1);
}

#[test]
fn the_waiter_moves_with_the_receiver_to_another_task() {
    /// Polls the receiver once, then hands it over.
    #[switch_runtime::task]
    fn polls_once(
        receiver: Receiver<u32>,
        handoff: Slot<Receiver<u32>>,
        polls: Rc<Cell<u32>>,
    ) -> impl Future<Output = ()> {
        let mut receiver = Some(receiver);
        std::future::poll_fn(move |cx| {
            polls.set(polls.get() + 1);
            let mut held = receiver.take().unwrap();
            assert!(std::pin::Pin::new(&mut held).poll(cx).is_pending());
            *handoff.borrow_mut() = Some(held);
            std::task::Poll::Ready(())
        })
    }
    let mut runtime = Runtime::new(0);
    let spawner = runtime.spawner();
    let (sender, receiver) = oneshot::channel();
    let (handoff, polls, out) = (slot(), Rc::new(Cell::new(0)), slot());
    spawner
        .spawn(polls_once(receiver, handoff.clone(), polls.clone()))
        .unwrap();
    runtime.poll(0).unwrap();
    let receiver = handoff.borrow_mut().take().unwrap();
    spawner.spawn(store(receiver, out.clone())).unwrap();
    runtime.poll(0).unwrap();
    sender.send(9).unwrap();
    runtime.poll(0).unwrap();
    assert_eq!(*out.borrow(), Some(Ok(9)));
    assert_eq!(polls.get(), 1);
}

#[test]
fn a_receiver_polled_outside_a_switch_task_panics() {
    let (_sender, mut receiver) = oneshot::channel::<u32>();
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let _ = std::pin::Pin::new(&mut receiver).poll(&mut cx);
    }))
    .unwrap_err();
}

// ---- JoinHandle ----

#[test]
fn joined_value_reaches_another_task() {
    let mut runtime = Runtime::new(0);
    let spawner = runtime.spawner();
    let (open, gate) = oneshot::channel();
    let handle = spawner.spawn_join(gated(gate, 41u32)).unwrap();
    let out = slot();
    spawner.spawn(store(handle, out.clone())).unwrap();
    run(&mut runtime);
    assert_eq!(*out.borrow(), None);
    open.send(()).unwrap();
    run(&mut runtime);
    assert_eq!(*out.borrow(), Some(Ok(41)));
}

#[test]
fn handle_awaited_after_its_task_finished() {
    let mut runtime = Runtime::new(0);
    let spawner = runtime.spawner();
    let (open, gate) = oneshot::channel();
    open.send(()).unwrap();
    let handle = spawner.spawn_join(gated(gate, 9u32)).unwrap();
    run(&mut runtime);
    assert_eq!(runtime.poll(0).unwrap().live_tasks, 0);
    let out = slot();
    spawner.spawn(store(handle, out.clone())).unwrap();
    runtime.poll(0).unwrap();
    assert_eq!(*out.borrow(), Some(Ok(9)));
}

#[test]
fn dropped_handle_drops_the_value() {
    let mut runtime = Runtime::new(0);
    let spawner = runtime.spawner();
    let drops = Rc::new(Cell::new(0));
    // Dropped before completion: the value drops when the task completes.
    let (open, gate) = oneshot::channel();
    let handle = spawner
        .spawn_join(gated(gate, Counted(drops.clone())))
        .unwrap();
    run(&mut runtime);
    drop(handle);
    assert_eq!(drops.get(), 0);
    open.send(()).unwrap();
    run(&mut runtime);
    assert_eq!(drops.get(), 1);
    // Dropped after completion: the value drops with the handle.
    let (open, gate) = oneshot::channel();
    open.send(()).unwrap();
    let handle = spawner
        .spawn_join(gated(gate, Counted(drops.clone())))
        .unwrap();
    run(&mut runtime);
    assert_eq!(drops.get(), 1);
    drop(handle);
    assert_eq!(drops.get(), 2);
}

#[test]
fn detached_spawn_drops_the_value_at_completion() {
    let mut runtime = Runtime::new(0);
    let spawner = runtime.spawner();
    let drops = Rc::new(Cell::new(0));
    let (open, gate) = oneshot::channel();
    spawner.spawn(gated(gate, Counted(drops.clone()))).unwrap();
    run(&mut runtime);
    assert_eq!(drops.get(), 0);
    open.send(()).unwrap();
    runtime.poll(0).unwrap();
    assert_eq!(drops.get(), 1);
}

#[switch_runtime::task]
async fn after_gate(gate: Receiver<()>) -> u32 {
    let _ = gate.await;
    3
}

#[test]
fn failed_spawn_join_returns_the_token() {
    let mut closed = Runtime::new(0);
    let spawner = closed.spawner();
    closed.shutdown();
    let (open, gate) = oneshot::channel();
    let error = spawner.spawn_join(after_gate(gate)).unwrap_err();
    assert_eq!(error.reason, RuntimeError::Closed);
    // The returned token still holds its argument: the gate it was built with.
    let mut runtime = Runtime::new(0);
    let spawner = runtime.spawner();
    let handle = spawner.spawn_join(error.token).unwrap();
    let out = slot();
    spawner.spawn(store(handle, out.clone())).unwrap();
    open.send(()).unwrap();
    run(&mut runtime);
    assert_eq!(*out.borrow(), Some(Ok(3)));
}

#[test]
fn shutdown_before_finish_cancels_the_handle() {
    let mut first = Runtime::new(0);
    let mut second = Runtime::new(0);
    let (_open, gate) = oneshot::channel();
    let handle = first.spawner().spawn_join(gated(gate, 1u32)).unwrap();
    run(&mut first);
    let out = slot();
    second.spawner().spawn(store(handle, out.clone())).unwrap();
    run(&mut second);
    assert_eq!(*out.borrow(), None);
    first.shutdown();
    run(&mut second);
    assert_eq!(*out.borrow(), Some(Err(Canceled)));
}

#[test]
fn handle_polled_after_shutdown_is_canceled() {
    let first = Runtime::new(0);
    let mut second = Runtime::new(0);
    let (_open, gate) = oneshot::channel();
    let handle = first.spawner().spawn_join(gated(gate, 1u32)).unwrap();
    drop(first);
    let out = slot();
    second.spawner().spawn(store(handle, out.clone())).unwrap();
    second.poll(0).unwrap();
    assert_eq!(*out.borrow(), Some(Err(Canceled)));
}

/// Panics on its first poll.
#[switch_runtime::task]
async fn panics(_argument: Counted) -> u32 {
    panic!("joined task panics");
}

#[test]
fn panic_cancels_the_handle_at_once() {
    let mut a = Runtime::new(0);
    let mut b = Runtime::new(0);
    let drops = Rc::new(Cell::new(0));
    let handle = a
        .spawner()
        .spawn_join(panics(Counted(drops.clone())))
        .unwrap();
    let out = slot();
    b.spawner().spawn(store(handle, out.clone())).unwrap();
    run(&mut b);
    assert_eq!(*out.borrow(), None);
    let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| a.poll(0))).unwrap_err();
    assert_eq!(payload.downcast_ref::<&str>(), Some(&"joined task panics"));
    b.poll(0).unwrap();
    assert_eq!(*out.borrow(), Some(Err(Canceled)));
    // The unwind dropped the async block's locals, the argument among them; the
    // poisoned future stays in its slot until shutdown.
    assert_eq!(drops.get(), 1);
    a.shutdown();
    assert_eq!(drops.get(), 1);
    drop(a);
    assert_eq!(drops.get(), 1);
}

#[derive(Debug, PartialEq)]
struct Odd(u32);

#[switch_runtime::task]
async fn checked_async(value: u32) -> Result<u32, Odd> {
    if value % 2 == 1 {
        return Err(Odd(value));
    }
    Ok(value / 2)
}

#[switch_runtime::task]
fn checked_plain(value: u32) -> impl Future<Output = Result<u32, Odd>> {
    async move {
        if value % 2 == 1 {
            return Err(Odd(value));
        }
        Ok(value / 2)
    }
}

#[test]
fn result_returning_tasks_in_both_forms() {
    let mut runtime = Runtime::new(0);
    let spawner = runtime.spawner();
    let outs: Vec<_> = (0..4).map(|_| slot()).collect();
    let handles = [
        spawner.spawn_join(checked_async(4)).unwrap(),
        spawner.spawn_join(checked_async(5)).unwrap(),
        spawner.spawn_join(checked_plain(6)).unwrap(),
        spawner.spawn_join(checked_plain(7)).unwrap(),
    ];
    for (handle, out) in handles.into_iter().zip(&outs) {
        spawner.spawn(store(handle, out.clone())).unwrap();
    }
    run(&mut runtime);
    let results: Vec<_> = outs.iter().map(|out| out.borrow_mut().take()).collect();
    assert_eq!(
        results,
        [
            Some(Ok(Ok(2))),
            Some(Ok(Err(Odd(5)))),
            Some(Ok(Ok(3))),
            Some(Ok(Err(Odd(7)))),
        ]
    );
}

#[test]
fn try_recv_takes_ready_value_or_canceled_outside_a_task() {
    let (sender, mut receiver) = oneshot::channel::<u32>();
    assert_eq!(receiver.try_recv(), None);
    sender.send(19).unwrap();
    assert_eq!(receiver.try_recv(), Some(Ok(19)));
    assert_eq!(receiver.try_recv(), Some(Err(Canceled)));

    let (sender, mut canceled) = oneshot::channel::<u32>();
    assert_eq!(canceled.try_recv(), None);
    drop(sender);
    assert_eq!(canceled.try_recv(), Some(Err(Canceled)));
}

#[test]
fn try_take_polls_outside_a_task_until_ready_and_consumes_once() {
    let mut runtime = Runtime::new(0);
    let spawner = runtime.spawner();
    let drops = Rc::new(Cell::new(0));
    let (open, gate) = oneshot::channel();
    let mut handle = spawner
        .spawn_join(gated(gate, Counted(drops.clone())))
        .unwrap();

    // Calling try_take outside a switch task while running returns None without panicking.
    assert!(handle.try_take().is_none());
    runtime.poll(0).unwrap();
    assert!(handle.try_take().is_none());

    open.send(()).unwrap();
    runtime.poll(0).unwrap();
    assert_eq!(drops.get(), 0);

    let taken = handle.try_take().expect("task completed").expect("ok");
    assert_eq!(drops.get(), 0);
    // A second try_take sees the result already consumed.
    assert!(matches!(handle.try_take(), Some(Err(Canceled))));
    drop(handle);
    assert_eq!(drops.get(), 0);
    drop(taken);
    assert_eq!(drops.get(), 1);
}

#[test]
fn try_take_reports_canceled_on_shutdown_drop_and_panic() {
    // Runtime shutdown before task completion.
    let mut runtime = Runtime::new(0);
    let (_open, gate) = oneshot::channel();
    let mut handle = runtime.spawner().spawn_join(gated(gate, 1u32)).unwrap();
    runtime.poll(0).unwrap();
    assert_eq!(handle.try_take(), None);
    runtime.shutdown();
    assert_eq!(handle.try_take(), Some(Err(Canceled)));

    // Runtime dropped before task completion.
    let runtime = Runtime::new(0);
    let (_open, gate) = oneshot::channel();
    let mut handle = runtime.spawner().spawn_join(gated(gate, 2u32)).unwrap();
    assert_eq!(handle.try_take(), None);
    drop(runtime);
    assert_eq!(handle.try_take(), Some(Err(Canceled)));

    // Task panics during poll.
    let mut runtime = Runtime::new(0);
    let drops = Rc::new(Cell::new(0));
    let mut handle = runtime
        .spawner()
        .spawn_join(panics(Counted(drops.clone())))
        .unwrap();
    assert_eq!(handle.try_take(), None);
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| runtime.poll(0))).is_err());
    assert_eq!(handle.try_take(), Some(Err(Canceled)));
    runtime.shutdown();
    assert_eq!(drops.get(), 1);
}
