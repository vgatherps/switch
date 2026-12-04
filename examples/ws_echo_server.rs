//! Echo WebSocket messages. Connect with any WebSocket client to `ws://ADDR:PORT/`.
//!
//! ```text
//! cargo build -p switch-examples --features ws --example ws_echo_server
//! taskset -c 0 target/debug/examples/ws_echo_server examples/tap.json 7000
//! ```
//!
//! For a tap, assign `192.0.2.1/24` to `cdnic0` and bring it up after the server
//! creates it; the server's address is `192.0.2.2`. The server runs until stopped.

use std::path::Path;
use std::time::Duration;

use switch::net::{Clock, IpListenEndpoint, Net, NetConfig, NetHandle, TcpStream, tcp};
use switch::nic::{Config, DEFAULT_NEIGHBOR_CAPACITY, Sizing, open};
use switch::ws::Limits;
use switch::{Runtime, Spawner};

// The listener's 4 waiting connections and up to 12 accepted ones.
const MAX_SOCKETS: usize = 16;
const BUFFER: usize = 64 * 1024;
const IDLE_SLEEP: Duration = Duration::from_millis(1);

#[switch::task]
async fn accept(
    spawner: Spawner,
    handle: NetHandle,
    socket: tcp::Config,
    port: u16,
) -> Result<(), String> {
    let local = IpListenEndpoint { addr: None, port };
    let mut listener = handle
        .tcp_listen(socket, local, 4)
        .map_err(|error| format!("listen TCP: {error}"))?;
    loop {
        let stream = listener
            .accept()
            .await
            .map_err(|error| format!("accept TCP: {error}"))?;
        spawner
            .spawn(echo(handle.clone(), stream))
            .map_err(|error| format!("spawn echo: {error}"))?;
    }
}

#[switch::task]
async fn echo(handle: NetHandle, stream: TcpStream) {
    let limits = Limits {
        max_message: 64 * 1024,
        max_send: 64 * 1024,
    };
    let mut ws = match switch::ws::net::accept_ws(&handle, stream, limits).await {
        Ok(ws) => ws,
        Err(error) => {
            eprintln!("upgrade WebSocket: {error}");
            return;
        }
    };
    loop {
        match ws.recv_with_sender().await {
            Ok(Some((message, mut sender))) => {
                if let Err(error) = sender.send(message.kind(), message.bytes()).await {
                    eprintln!("echo WebSocket: {error}");
                    return;
                }
            }
            Ok(None) => {
                println!("WebSocket closed");
                return;
            }
            Err(error) => {
                eprintln!("receive WebSocket: {error}");
                return;
            }
        }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let (Some(config), Some(port)) = (args.next(), args.next()) else {
        return Err("usage: ws_echo_server CONFIG PORT".into());
    };
    let config = Config::load(Path::new(&config))?;
    let port = port.parse()?;
    let socket = tcp::Config {
        rx_capacity: BUFFER,
        tx_capacity: BUFFER,
        mss_cap: Some(config.mtu - 40),
    };
    let sizing = Sizing {
        frame_share: MAX_SOCKETS * tcp::tx_mbuf_budget(&socket, usize::from(config.mtu)),
        max_sockets: MAX_SOCKETS,
        max_udp_sockets: 0,
        rx_staging: 32,
        tx_pending: 32,
        neighbor_capacity: DEFAULT_NEIGHBOR_CAPACITY,
    };
    let clock = Clock::new();
    // SAFETY: this thread owns the device and its packets; EAL outlives the port.
    let opened = unsafe { open(&config, &sizing, None, &mut || clock.now()) }?;
    println!("{}", opened.report);
    let _eal = opened.eal;
    let mut net = Net::new(opened.stack, NetConfig { ingress_budget: 32 });
    let mut runtime = Runtime::new(clock.ns());
    let spawner = runtime.spawner();
    let mut listener = spawner.spawn_join(accept(spawner.clone(), net.handle(), socket, port))?;
    let result: Result<(), Box<dyn std::error::Error>> = loop {
        if let Some(done) = listener.try_take() {
            break done
                .map_err(|error| Box::<dyn std::error::Error>::from(error))
                .and_then(|res| res.map_err(Into::into));
        }
        let (now, tick) = clock.sample();
        match switch::net::round(&mut net, &mut runtime, now, tick) {
            Ok(false) => std::thread::sleep(IDLE_SLEEP),
            Ok(true) => {}
            Err(error) => break Err(error.into()),
        }
    };
    runtime.shutdown();
    let stack = net
        .into_stack()
        .map_err(|_| "a socket or handle outlived the tasks")?;
    stack
        .into_port()
        .try_close()
        .map_err(|(_, error)| format!("port close: {error}"))?;
    result
}
