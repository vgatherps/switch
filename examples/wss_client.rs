//! Print messages from a public TLS 1.3 WebSocket feed, then close cleanly.
//! On a machine with a real NIC, use a config with a gateway:
//!
//! ```text
//! cargo build -p switch-examples --features ws --example wss_client
//! taskset -c 0 target/debug/examples/wss_client /etc/switch/dut.json stream.binance.com 9443 /ws/btcusdt@bookTicker 3 /etc/ssl/certs/ca-certificates.crt
//! ```
//!
//! Arguments after CONFIG default to the values above. The peer is Binance's
//! public book-ticker feed. The tap recipe is in `examples/README.md`.

use std::net::{SocketAddr, ToSocketAddrs};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use switch::net::{Clock, IpEndpoint, IpListenEndpoint, Net, NetConfig, NetHandle, tcp, within};
use switch::nic::{Config, DEFAULT_NEIGHBOR_CAPACITY, Sizing, open};
use switch::tls::rustls::pki_types::{CertificateDer, pem::PemObject};
use switch::tls::rustls::{ClientConfig, RootCertStore};
use switch::tls::tls13_config;
use switch::ws::Limits;
use switch::{Runtime, Spawner};

const WAIT: Duration = Duration::from_secs(10);
const BUFFER: usize = 64 * 1024;
const IDLE_SLEEP: Duration = Duration::from_millis(1);
const LIMITS: Limits = Limits {
    max_message: 64 * 1024,
    max_send: 4096,
};

struct Feed {
    host: String,
    path: String,
    messages: usize,
    tls: Arc<ClientConfig>,
}

#[switch::task]
async fn read_feed(
    handle: NetHandle,
    spawner: Spawner,
    socket: tcp::Config,
    server: IpEndpoint,
    feed: Feed,
) -> Result<(), String> {
    let connecting = async {
        let local = IpListenEndpoint {
            addr: None,
            port: 40000,
        };
        let stream = handle
            .tcp_connect(socket, server, local)
            .await
            .map_err(|error| error.to_string())?;
        switch::ws::net::connect(
            &handle,
            stream,
            feed.tls,
            &feed.host,
            server.port,
            &feed.path,
            LIMITS,
        )
        .await
        .map_err(|error| error.to_string())
    };
    let mut ws = within(&spawner, WAIT, connecting)
        .await
        .ok_or("connect timed out")??;
    for _ in 0..feed.messages {
        let message = within(&spawner, WAIT, ws.recv())
            .await
            .ok_or("receive timed out")?
            .map_err(|error| error.to_string())?
            .ok_or("feed closed before the requested message count")?;
        println!("{}", message.text().ok_or("feed sent a binary message")?);
    }
    let closing = async {
        ws.close(1000, "done")
            .await
            .map_err(|error| error.to_string())?;
        while ws
            .recv()
            .await
            .map_err(|error| error.to_string())?
            .is_some()
        {}
        Ok::<(), String>(())
    };
    within(&spawner, WAIT, closing)
        .await
        .ok_or("close timed out")??;
    println!("WebSocket closed");
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let config = args
        .next()
        .ok_or("usage: wss_client CONFIG [HOST PORT PATH MESSAGES CA_PEM]")?;
    let host = args.next().unwrap_or_else(|| "stream.binance.com".into());
    let port = args.next().unwrap_or_else(|| "9443".into()).parse()?;
    let path = args
        .next()
        .unwrap_or_else(|| "/ws/btcusdt@bookTicker".into());
    let messages = args.next().unwrap_or_else(|| "3".into()).parse()?;
    let roots = args
        .next()
        .unwrap_or_else(|| "/etc/ssl/certs/ca-certificates.crt".into());
    // Look up the server and load the certificates before opening the card.
    let server = (host.as_str(), port)
        .to_socket_addrs()?
        .find_map(|address| match address {
            SocketAddr::V4(address) => Some(address),
            SocketAddr::V6(_) => None,
        })
        .ok_or("host has no IPv4 address")?;
    let mut root_store = RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(roots)? {
        root_store.add(cert?)?;
    }
    let tls = tls13_config(root_store);
    let feed = Feed {
        host,
        path,
        messages,
        tls,
    };
    let config = Config::load(Path::new(&config))?;
    let socket = tcp::Config {
        rx_capacity: BUFFER,
        tx_capacity: BUFFER,
        mss_cap: Some(config.path_mtu(*server.ip()) - 40),
    };
    let sizing = Sizing {
        frame_share: tcp::tx_mbuf_budget(&socket, usize::from(config.mtu)),
        max_sockets: 1,
        max_udp_sockets: 0,
        rx_staging: 32,
        tx_pending: 32,
        neighbor_capacity: DEFAULT_NEIGHBOR_CAPACITY,
    };
    let clock = Clock::new();
    // SAFETY: this thread alone uses the card, and `_eal` lives until it is closed.
    let opened = unsafe { open(&config, &sizing, None, &mut || clock.now()) }?;
    println!("{}", opened.report);
    let _eal = opened.eal;
    let mut net = Net::new(opened.stack, NetConfig { ingress_budget: 32 });
    let mut runtime = Runtime::new(clock.ns());
    let spawner = runtime.spawner();
    let mut job = spawner.spawn_join(read_feed(
        net.handle(),
        spawner.clone(),
        socket,
        IpEndpoint::new((*server.ip()).into(), port),
        feed,
    ))?;
    let result: Result<(), Box<dyn std::error::Error>> = loop {
        if let Some(done) = job.try_take() {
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
        .map_err(|_| "a task still owns a socket or handle")?;
    stack
        .into_port()
        .try_close()
        .map_err(|(_, error)| format!("port close: {error}"))?;
    result
}
