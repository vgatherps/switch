//! Running a Net's tasks: the loop owner's round (receive, poll, send), a monotonic [`Clock`],
//! and the races tasks bound their waits with.

use std::fmt;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use switch_runtime::{Runtime, RuntimeError, Spawner};

use crate::{Instant, Net, TurnError};

/// Monotonic clock anchored at creation, producing matching stack [`Instant`]s (microseconds)
/// and `u64` nanosecond runtime ticks from a single `std::time::Instant` reading.
#[derive(Debug, Clone, Copy)]
pub struct Clock {
    origin: std::time::Instant,
}

impl Clock {
    /// Starts a new clock anchored at the current monotonic instant.
    pub fn new() -> Self {
        Self { origin: std::time::Instant::now() }
    }

    /// Samples the clock once and returns `(now, tick_ns)` for [`round`], [`Net::receive`],
    /// and [`Runtime::poll`].
    #[inline]
    pub fn sample(&self) -> (Instant, u64) {
        let elapsed = self.origin.elapsed();
        let ns = u64::try_from(elapsed.as_nanos()).expect("clock elapsed fits u64 nanoseconds");
        (Instant::from_micros((ns / 1_000) as i64), ns)
    }

    /// Elapsed microseconds as a stack [`Instant`].
    #[inline]
    pub fn now(&self) -> Instant {
        self.sample().0
    }

    /// Elapsed monotonic nanoseconds, for [`Runtime::poll`] and relative sleeps.
    #[inline]
    pub fn ns(&self) -> u64 {
        self.sample().1
    }

    /// Elapsed [`Duration`] since creation.
    #[inline]
    pub fn elapsed(&self) -> Duration {
        self.origin.elapsed()
    }
}

impl Default for Clock {
    fn default() -> Self {
        Self::new()
    }
}

/// Error from [`round`].
#[derive(Debug)]
pub enum RoundError {
    /// The receive or send step failed. When the receive step fails, the round stops there:
    /// no runtime poll and no send step.
    Turn(TurnError),
    /// The runtime poll failed; the send step did not run.
    Runtime(RuntimeError),
}

impl fmt::Display for RoundError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Turn(error) => error.fmt(f),
            Self::Runtime(error) => write!(f, "runtime error: {error:?}"),
        }
    }
}

impl std::error::Error for RoundError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Turn(error) => Some(error),
            Self::Runtime(_) => None,
        }
    }
}

/// One round: [`net.receive(now)`](Net::receive), [`rt.poll(tick)`](Runtime::poll), then
/// [`net.send()`](Net::send). The send step can attempt a reply queued by a task woken in this
/// round; transmission can still wait for peer or card capacity.
///
/// `now` is the network stack's time in microseconds and `tick` the runtime's tick; take both from one
/// clock reading (see [`Clock::sample`]). Ticks must be nanoseconds if any task uses [`within`].
///
/// Never sleeps. Returns `true` if packets arrived or were processed, the card accepted packets,
/// or the runtime polled a task; when sharing a card, also if daemon events arrived or sends
/// were committed to the daemon. It also returns `true` while received packets await processing
/// or outgoing packets await the card. A loop that sleeps on `false` should wake by
/// [`Net::poll_at`] at the latest.
pub fn round(net: &mut Net, rt: &mut Runtime, now: Instant, tick: u64) -> Result<bool, RoundError> {
    let received = net.receive(now).map_err(RoundError::Turn)?;
    let polled = rt.poll(tick).map_err(RoundError::Runtime)?;
    let sent = net.send().map_err(RoundError::Turn)?;
    Ok(received.moved()
        || received.rx_staged > 0
        || polled.tasks_polled > 0
        || sent.tx_accepted > 0
        || sent.tx_pending > 0)
}

/// Races two futures: `Some` with `a`'s output if `a` finishes, `None` if `b` finishes first
/// (its output is discarded). Each poll polls `a` before `b`, so `a` wins when both are ready.
/// The future that did not finish is dropped, and with it whatever it owns; borrowed values
/// stay with their owner. To keep an `Unpin` `b` for another race, pass `&mut b`.
pub async fn first<A: Future, B: Future>(a: A, b: B) -> Option<A::Output> {
    let (mut a, mut b) = (pin!(a), pin!(b));
    poll_fn(|cx| match a.as_mut().poll(cx) {
        Poll::Ready(out) => Poll::Ready(Some(out)),
        Poll::Pending => b.as_mut().poll(cx).map(|_| None),
    })
    .await
}

/// Bounds `work` by a time limit: `Some` with its output if it finishes in time, `None` once
/// `limit` has passed, in which case `work` is dropped with whatever it owns.
///
/// The limit is a runtime sleep of `limit` in nanoseconds, counted from the runtime's latest
/// accepted tick at the first poll. It has passed once a poll's tick reaches the deadline.
/// `work` is polled first, so work that is ready wins even after the deadline. The runtime's
/// ticks (initial, every poll, every relative sleep) must be monotonic nanoseconds; in any other
/// unit every limit is off by the ratio. `spawner` must belong to the runtime that polls this
/// task.
///
/// # Panics
///
/// If `limit` does not fit in `u64` nanoseconds, if the deadline overflows, or, when the sleep
/// is polled, if `spawner` belongs to another runtime.
pub async fn within<F: Future>(spawner: &Spawner, limit: Duration, work: F) -> Option<F::Output> {
    let ticks = u64::try_from(limit.as_nanos()).expect("limit fits u64 nanoseconds");
    let sleep = spawner.sleep(ticks).expect("within deadline overflowed");
    let (mut work, mut sleep) = (pin!(work), pin!(sleep));
    poll_fn(|cx| match work.as_mut().poll(cx) {
        Poll::Ready(out) => Poll::Ready(Some(out)),
        Poll::Pending => match sleep.as_mut().poll(cx) {
            Poll::Ready(result) => {
                result.expect("a sleep in the task's own open Runtime");
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        },
    })
    .await
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::error::Error as _;
    use std::future::{pending, ready};
    use std::rc::Rc;

    use super::*;

    #[switch_runtime::task]
    async fn timeout(spawner: Spawner, completed: Rc<Cell<Option<bool>>>) {
        let result = within(&spawner, Duration::from_nanos(123_456), pending::<()>()).await;
        completed.set(Some(result.is_none()));
    }

    #[test]
    fn sub_millisecond_timeout_expires_at_exact_deadline() {
        let start = 1_000_037;
        let deadline = start + 123_456;
        let mut runtime = Runtime::new(start);
        let spawner = runtime.spawner();
        let completed = Rc::new(Cell::new(None));
        spawner.spawn(timeout(spawner.clone(), completed.clone())).unwrap();

        runtime.poll(start).unwrap();
        assert_eq!(completed.get(), None);
        runtime.poll(start).unwrap();
        assert_eq!(completed.get(), None);
        runtime.poll(deadline - 1).unwrap();
        assert_eq!(completed.get(), None);
        runtime.poll(deadline).unwrap();
        assert_eq!(completed.get(), Some(true));
    }

    #[test]
    #[should_panic(expected = "limit fits u64 nanoseconds")]
    fn timeout_rejects_duration_larger_than_u64_nanoseconds() {
        let runtime = Runtime::new(0);
        let spawner = runtime.spawner();
        let mut future = pin!(within(&spawner, Duration::from_secs(u64::MAX), pending::<()>()));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        let _ = future.as_mut().poll(&mut context);
    }

    #[test]
    #[should_panic(expected = "within deadline overflowed")]
    fn timeout_reports_deadline_overflow() {
        let runtime = Runtime::new(u64::MAX);
        let spawner = runtime.spawner();
        let mut future = pin!(within(&spawner, Duration::from_nanos(1), pending::<()>()));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        let _ = future.as_mut().poll(&mut context);
    }

    struct DropFlag(Rc<Cell<bool>>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }

    #[test]
    fn first_prefers_a_when_both_ready_and_drops_loser() {
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());

        // Both ready: `a` wins and `b` is dropped without polling.
        let b_polled = Rc::new(Cell::new(false));
        let b_dropped = Rc::new(Cell::new(false));
        let (bp, bd) = (b_polled.clone(), b_dropped.clone());
        let b_flag = DropFlag(bd);
        let b = async move {
            let _flag = b_flag;
            bp.set(true);
        };
        let mut fut = pin!(first(ready(42u32), b));
        assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(Some(42)));
        assert!(!b_polled.get());
        assert!(b_dropped.get());

        // `b` ready while `a` pending: returns `None` and drops `a`.
        let a_dropped = Rc::new(Cell::new(false));
        let a_flag = DropFlag(a_dropped.clone());
        let a = async move {
            let _flag = a_flag;
            pending::<u32>().await
        };
        let mut fut = pin!(first(a, ready(())));
        assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(None));
        assert!(a_dropped.get());
    }

    #[test]
    fn clock_sample_produces_consistent_micros_and_nanos() {
        let clock = Clock::new();
        let (now, ns) = clock.sample();
        assert_eq!(now.total_micros(), (ns / 1_000) as i64);
        assert!(clock.ns() >= ns);
    }

    #[test]
    fn round_error_implements_display_and_error() {
        let turn_err = RoundError::Turn(TurnError::HostLost(
            switch_junction::session::Lost::Disconnected,
        ));
        assert!(!turn_err.to_string().is_empty());
        assert!(turn_err.source().is_some());

        let rt_err = RoundError::Runtime(RuntimeError::Closed);
        assert!(rt_err.to_string().contains("Closed"));
        assert!(rt_err.source().is_none());
    }
}
