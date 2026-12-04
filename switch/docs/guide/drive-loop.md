# The drive loop

The drive loop is the loop in `main` that receives and sends packets and runs tasks. A round is one iteration of that loop.

## A round

The loop samples a [`Clock`](crate::net::Clock) and calls [`round`](crate::net::round):

```rust
use switch::Runtime;
use switch::net::{Clock, Net, RoundError};

fn drive(net: &mut Net, rt: &mut Runtime, clock: &Clock) -> Result<(), RoundError> {
    loop {
        let (now, tick) = clock.sample();
        switch::net::round(net, rt, now, tick)?;
    }
}
```

```text
        read the clock once
                |
                v
   +------------------------+
   | receive                |  take packets from the card, answer what TCP
   |   net.receive(now)     |  must answer, wake the tasks whose sockets
   +------------------------+  have something for them
                |
                v
   +------------------------+
   | run tasks              |  each woken task runs until it waits again;
   |   rt.poll(tick)        |  what it sends is queued on its socket
   +------------------------+
                |
                v
   +------------------------+
   | send                   |  queued data goes to the card
   |   net.send()           |
   +------------------------+
                |
                v
        back to the top
```

If your loop needs to do work between steps, call [`net.receive(now)`](crate::net::Net::receive), [`rt.poll(tick)`](crate::Runtime::poll) and [`net.send()`](crate::net::Net::send) in that order instead of `round`.

## The clock

`now` is the network's time, an [`Instant`](crate::net::Instant) counted in microseconds, which TCP uses for its timers. `tick` is the runtime's tick from [Your first task](crate::guide::first_task).

[`Clock`](crate::net::Clock) reads the monotonic clock once per round and returns matching `(now, tick)` from [`Clock::sample`](crate::net::Clock::sample), with ticks in nanoseconds so the [timeout helpers](crate::guide::timeouts) convert `Duration`s accurately.

Both times must be monotonic. Pass the same `Clock` to `open` (`&mut || clock.now()`) and start the runtime with `Runtime::new(clock.ns())` so its clock starts no later than the first round.

## Going round without pause, or sleeping

The loop above busy-polls. `docs/operations/cpus.md` in the repository explains how to isolate a CPU for it.

A program that shares its CPU can sleep when a round did nothing. `round` returns `false` when no packet was received or sent, none is waiting, and no task ran. When driving a single task spawned with [`Spawner::spawn_join`](crate::Spawner::spawn_join), call [`JoinHandle::try_take`](crate::JoinHandle::try_take) from the loop to check whether it finished without needing a switch task context:

```rust
use std::time::Duration;

use switch::{JoinHandle, Runtime};
use switch::net::{Clock, Net};

const IDLE_SLEEP: Duration = Duration::from_millis(1);

fn drive_until<T>(
    net: &mut Net,
    rt: &mut Runtime,
    clock: &Clock,
    job: &mut JoinHandle<T>,
) -> Result<T, Box<dyn std::error::Error>> {
    loop {
        if let Some(done) = job.try_take() {
            return Ok(done?);
        }
        let (now, tick) = clock.sample();
        if !switch::net::round(net, rt, now, tick)? {
            std::thread::sleep(IDLE_SLEEP);
        }
    }
}
```

While the loop sleeps, nothing is received and no timer fires, so everything can be late by the length of the sleep. [`net.poll_at()`](crate::net::Net::poll_at) gives the time of the network's next timer; the runtime has no such call for tasks' sleeps.

## When a round fails

`round` returns a [`RoundError`](crate::net::RoundError), which is `Turn` for a receive or send error and `Runtime` for a poll error. `RoundError` implements `Display` and `std::error::Error`, so `?` converts it into `Box<dyn std::error::Error>` directly. When the loop breaks on an error, [shut down](crate::guide::shutdown) the runtime and close the card or session before returning it.

Next: [Opening sockets](crate::guide::sockets).
