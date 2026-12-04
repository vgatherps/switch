//! The same TCP client as `tcp_client_local.rs`, connected through a running
//! `switch-junctiond` instead of owning the NIC.
//!
//! ```text
//! cargo build -p switch-examples --features net --example tcp_client_junction
//! taskset -c 2 target/debug/examples/tcp_client_junction /tmp/example-junction/control.sock 192.0.2.1:7000
//! ```
//!
//! Pin the process before it connects: `Session::connect` starts a background thread
//! that inherits the caller's CPU affinity.
//!
//! The peer is the Python TCP server in `tcp_client_local.rs`. Start the daemon with
//! `taskset -c 0 target/debug/switch-junctiond --config examples/tap.json --dir /tmp/example-junction --control-cpus 1`,
//! then assign `192.0.2.1/24` to `cdnic0` and bring it up before starting the client.

use std::net::{SocketAddr, ToSocketAddrs};
use std::path::Path;
use std::time::{Duration, Instant as WallInstant};

use switch::Runtime;
use switch::junction::session::Session;
use switch::net::{Clock, Error, IpEndpoint, IpListenEndpoint, Net, NetHandle, RemoteConfig, tcp};

const BUFFER: usize = 64 * 1024;
const IDLE_SLEEP: Duration = Duration::from_millis(1);
const LIMIT: Duration = Duration::from_secs(30);
/// Socket slots this session asks the daemon for.
const MAX_SOCKETS: u16 = 1;
/// There is no ephemeral port allocator; the local port must be nonzero.
const LOCAL_PORT: u16 = 40000;

/// Runs the conversation and returns its result through the task's `JoinHandle`.
#[switch::task]
async fn talk(handle: NetHandle, server: IpEndpoint, socket: tcp::Config) -> Result<(), Error> {
    let local = IpListenEndpoint { addr: None, port: LOCAL_PORT };
    let stream = handle.tcp_connect(socket, server, local).await?;
    let (mut rx, mut tx) = stream.split();

    let line = b"hello\n";
    tx.room(line.len()).await?;
    let mut frame = handle.tx_frame().await;
    frame.as_mut()[..line.len()].copy_from_slice(line);
    frame.truncate(line.len());
    let mut frame = frame.freeze();
    loop {
        match tx.try_send(frame) {
            Ok(()) => break,
            Err((returned, Error::Full)) => {
                frame = returned;
                tx.room(frame.len()).await?;
            }
            Err((_returned, error)) => return Err(error),
        }
    }

    loop {
        match rx.recv().await {
            Ok(frame) => print!("{}", String::from_utf8_lossy(frame.payload())),
            Err(Error::Finished) => break,
            Err(error) => return Err(error),
        }
    }

    tx.shutdown();
    tx.delivered().await;
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let (Some(control), Some(server)) = (args.next(), args.next()) else {
        return Err("usage: tcp_client_junction CONTROL_SOCKET HOST:PORT".into());
    };
    let Some(SocketAddr::V4(server)) = server.to_socket_addrs()?.find(SocketAddr::is_ipv4) else {
        return Err("server has no IPv4 address".into());
    };

    let socket = tcp::Config { rx_capacity: BUFFER, tx_capacity: BUFFER, mss_cap: None };
    let session = Session::connect(Path::new(&control), MAX_SOCKETS)
        .map_err(|error| format!("connect {control}: {error}"))?;
    // The daemon's MTU: its frame capacity plus 28 bytes of IP and UDP headers.
    let mtu = session.frame_capacity() as usize + 28;
    let mut net = Net::remote(session, RemoteConfig { tx_frames: tcp::tx_mbuf_budget(&socket, mtu) });

    let clock = Clock::new();
    let mut rt = Runtime::new(clock.ns());
    let server = IpEndpoint::new((*server.ip()).into(), server.port());
    let mut job = rt.spawner().spawn_join(talk(net.handle(), server, socket))?;

    let result: Result<(), Box<dyn std::error::Error>> = loop {
        if let Some(done) = job.try_take() {
            break done
                .map_err(|error| Box::<dyn std::error::Error>::from(error))
                .and_then(|res| res.map_err(|error| format!("connection: {error}").into()));
        }
        if clock.elapsed() > LIMIT {
            break Err(format!("not finished after {LIMIT:?}").into());
        }
        let (now, tick) = clock.sample();
        match switch::net::round(&mut net, &mut rt, now, tick) {
            Ok(false) => std::thread::sleep(IDLE_SLEEP),
            Ok(true) => {}
            Err(error) => break Err(error.into()),
        }
    };

    rt.shutdown();
    let mut session = net.into_session().map_err(|_net| "a socket or handle outlived the task")?;
    let deadline = WallInstant::now() + Duration::from_secs(10);
    while !session.closed() {
        // Until the end of the session can be sent, `finish` fails: poll and try again.
        let _ = session.finish();
        if let Err(error) = session.poll(|_, _| {}, |_, _, _| {}) {
            return result.and(Err(format!("finish session: {error}").into()));
        }
        if WallInstant::now() >= deadline {
            return result.and(Err("session finish timed out".into()));
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    println!("session finished");
    result
}
