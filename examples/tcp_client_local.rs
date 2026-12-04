//! Connects to a TCP server from a switch task over the local backend, sends one line,
//! prints what the server sends back, and shuts down once the server closes its side.
//!
//! ```text
//! cargo build -p switch-examples --features net --example tcp_client_local
//! taskset -c 0 target/debug/examples/tcp_client_local examples/tap.json 192.0.2.1:7000
//! ```
//!
//! `switch::nic::open` needs a calling thread allowed on exactly one CPU, hence `taskset`.
//! To try it without a NIC (Linux with `CAP_NET_ADMIN` and `/dev/net/tun`, or the
//! Docker image), use `tap.json` next to this file, start a kernel-side server, start
//! the client, and give the tap device its kernel address once the client created it:
//!
//! ```text
//! python3 -c 'import socket; s = socket.create_server(("0.0.0.0", 7000)); c, _ = s.accept(); c.recv(100); c.sendall(b"tick\n"); c.close()' &
//! taskset -c 0 target/debug/examples/tcp_client_local examples/tap.json 192.0.2.1:7000 &
//! until ip link show cdnic0 >/dev/null 2>&1; do sleep 0.1; done
//! ip addr add 192.0.2.1/24 dev cdnic0 && ip link set cdnic0 up
//! wait
//! ```

use std::net::{SocketAddr, ToSocketAddrs};
use std::path::Path;
use std::time::Duration;

use switch::Runtime;
use switch::net::{Clock, Error, IpEndpoint, IpListenEndpoint, Net, NetConfig, NetHandle, tcp};
use switch::nic::{Config, open, tcp_sizing};

const BUFFER: usize = 64 * 1024;
/// The longest sleep after a round that moved nothing: the kernel peer shares the CPU.
const IDLE_SLEEP: Duration = Duration::from_millis(1);
const LIMIT: Duration = Duration::from_secs(30);

/// Runs the conversation and returns its result through the task's `JoinHandle`.
#[switch::task]
async fn talk(handle: NetHandle, server: IpEndpoint, socket: tcp::Config) -> Result<(), Error> {
    let local = IpListenEndpoint { addr: None, port: 0 };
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
    let (Some(config), Some(server)) = (args.next(), args.next()) else {
        return Err("usage: tcp_client_local CONFIG HOST:PORT".into());
    };
    let config = Config::load(Path::new(&config))?;
    // Name lookup goes through the kernel and blocks, so do it before opening the card.
    let Some(SocketAddr::V4(server)) = server.to_socket_addrs()?.find(SocketAddr::is_ipv4) else {
        return Err("server has no IPv4 address".into());
    };

    let socket = tcp::Config {
        rx_capacity: BUFFER,
        tx_capacity: BUFFER,
        mss_cap: Some(config.path_mtu(*server.ip()) - 40),
    };
    let sizing = tcp_sizing(1, &socket, config.mtu);

    // Every receive and every poll gets its time from this one clock.
    let clock = Clock::new();
    // SAFETY: this thread alone uses the card and everything made from it, and `_eal`
    // lives until the card is closed.
    let opened = unsafe { open(&config, &sizing, None, &mut || clock.now()) }?;
    println!("{}", opened.report);
    let _eal = opened.eal;

    let mut net = Net::new(opened.stack, NetConfig::default());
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
    net.close(Duration::from_secs(10))?;
    println!("port closed");
    result
}
