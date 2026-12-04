//! Runnable end-to-end smoke tests for core `examples/` (`tcp_client_local`, `ws_echo_server`,
//! and `tcp_client_junction`).
//!
//! Runs the actual compiled example binaries over Linux DPDK `net_tap` against kernel sockets so
//! example code stays executable, not merely compile-checked.

#![cfg(target_os = "linux")]

use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self(Some(child))
    }

    fn take(&mut self) -> Child {
        self.0.take().expect("child already taken")
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("switch-example-smoke-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn target_profile_dir() -> PathBuf {
    // Current test binary lives at `<target>/<profile>/deps/<test-exe>`.
    std::env::current_exe()
        .expect("current_exe")
        .parent()
        .expect("deps dir")
        .parent()
        .expect("profile dir")
        .to_path_buf()
}

fn ensure_example_built(name: &str) -> PathBuf {
    let bin = target_profile_dir().join("examples").join(name);
    if !bin.exists() {
        let status = Command::new("cargo")
            .args(["build", "--locked", "-p", "switch-examples", "--features", "ws", "--example", name])
            .status()
            .expect("invoke cargo build for example");
        assert!(status.success(), "building example {name} failed");
    }
    assert!(bin.exists(), "example binary missing at {}", bin.display());
    bin
}

fn ensure_junctiond_built() -> PathBuf {
    let bin = target_profile_dir().join("switch-junctiond");
    if !bin.exists() {
        let status = Command::new("cargo")
            .args(["build", "--locked", "-p", "switch-junctiond", "--bin", "switch-junctiond"])
            .status()
            .expect("invoke cargo build for switch-junctiond");
        assert!(status.success(), "building switch-junctiond failed");
    }
    assert!(bin.exists(), "switch-junctiond missing at {}", bin.display());
    bin
}

fn write_tap_config(dir: &Path, iface: &str, prefix: &str, guest_cidr: &str) -> PathBuf {
    let path = dir.join("tap.json");
    let json = format!(
        r#"{{
  "version": 1,
  "device": {{"vdev": "net_tap0,iface={iface}"}},
  "mac": null,
  "ipv4": "{guest_cidr}",
  "gateway": null,
  "mtu": 1500,
  "paths": [],
  "offloads": {{"rx_checksum": false, "tx_tcp_checksum": false, "tx_udp_checksum": false}},
  "rx_timestamps": false,
  "descriptors": 1024,
  "eal": {{"file_prefix": "{prefix}", "extra": ["--no-huge", "-m", "256", "--no-shconf"]}}
}}
"#
    );
    fs::write(&path, json).expect("write tap config");
    path
}

fn wait_and_configure_tap(iface: &str, host_cidr: &str) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let ok = Command::new("ip")
            .args(["link", "show", iface])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("run ip link show")
            .success();
        if ok {
            break;
        }
        assert!(Instant::now() < deadline, "tap interface {iface} did not appear in time");
        thread::sleep(Duration::from_millis(25));
    }
    let add = Command::new("ip")
        .args(["addr", "add", host_cidr, "dev", iface])
        .status()
        .expect("ip addr add");
    assert!(add.success(), "ip addr add failed on {iface}");
    let up = Command::new("ip")
        .args(["link", "set", iface, "up"])
        .status()
        .expect("ip link set up");
    assert!(up.success(), "ip link set up failed on {iface}");
}

#[test]
fn smoke_tcp_client_local() {
    let bin = ensure_example_built("tcp_client_local");
    let tmp = TempDir::new("local");
    let cfg = write_tap_config(tmp.path(), "smkl0", "smk-local", "192.0.2.2/24");

    let listener = TcpListener::bind("0.0.0.0:0").expect("bind kernel tcp listener");
    let port = listener.local_addr().unwrap().port();
    let server = thread::spawn(move || {
        let (mut sock, _) = listener.accept().expect("accept tcp_client_local");
        sock.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let mut buf = [0u8; 6];
        sock.read_exact(&mut buf).expect("read hello");
        assert_eq!(&buf, b"hello\n");
        sock.write_all(b"smoke-local-ok\n").expect("write reply");
        sock.shutdown(std::net::Shutdown::Write).unwrap();
    });

    let child = Command::new(&bin)
        .arg(&cfg)
        .arg(format!("192.0.2.1:{port}"))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn tcp_client_local");
    let mut guard = ChildGuard::new(child);

    wait_and_configure_tap("smkl0", "192.0.2.1/24");
    let output = guard.take().wait_with_output().expect("wait tcp_client_local");
    server.join().expect("server thread");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "tcp_client_local failed: stdout={stdout}\nstderr={stderr}");
    assert!(stdout.contains("smoke-local-ok"), "missing server reply in stdout: {stdout}");
    assert!(stdout.contains("port closed"), "missing clean close in stdout: {stdout}");
}

#[test]
fn smoke_ws_echo_server() {
    let bin = ensure_example_built("ws_echo_server");
    let tmp = TempDir::new("ws");
    let cfg = write_tap_config(tmp.path(), "smkw0", "smk-ws", "192.0.2.2/24");

    let child = Command::new(&bin)
        .arg(&cfg)
        .arg("7000")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn ws_echo_server");
    let _guard = ChildGuard::new(child);

    wait_and_configure_tap("smkw0", "192.0.2.1/24");

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut stream = loop {
        match TcpStream::connect_timeout(&"192.0.2.2:7000".parse().unwrap(), Duration::from_secs(2)) {
            Ok(s) => break s,
            Err(e) if Instant::now() < deadline => {
                let _ = e;
                thread::sleep(Duration::from_millis(50));
            }
            Err(e) => panic!("connect to ws_echo_server failed: {e}"),
        }
    };
    stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    stream.set_write_timeout(Some(Duration::from_secs(10))).unwrap();

    // RFC 6455 §1.3 test key -> expected accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=
    stream
        .write_all(
            b"GET / HTTP/1.1\r\nHost: 192.0.2.2:7000\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
              Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
        )
        .expect("send upgrade");
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        stream.read_exact(&mut byte).expect("read upgrade response");
        head.push(byte[0]);
    }
    let head_str = String::from_utf8_lossy(&head);
    assert!(head_str.starts_with("HTTP/1.1 101"), "unexpected status: {head_str}");
    assert!(head_str.contains("s3pPLMBiTxaQ9kYGzzhZRbK+xOo="), "missing accept key: {head_str}");

    // Send one masked Text frame ("hello-ws-smoke", 14 B) with mask [1, 2, 3, 4].
    let payload = b"hello-ws-smoke";
    let mask = [1u8, 2, 3, 4];
    let mut frame = vec![0x81, 0x80 | (payload.len() as u8)];
    frame.extend_from_slice(&mask);
    for (i, &b) in payload.iter().enumerate() {
        frame.push(b ^ mask[i & 3]);
    }
    stream.write_all(&frame).expect("send ws text frame");

    // Read unmasked server echo frame.
    let mut hdr = [0u8; 2];
    stream.read_exact(&mut hdr).expect("read echo header");
    assert_eq!(hdr[0], 0x81, "expected FIN|Text");
    assert_eq!(hdr[1], payload.len() as u8, "expected unmasked length");
    let mut echoed = vec![0u8; payload.len()];
    stream.read_exact(&mut echoed).expect("read echo payload");
    assert_eq!(echoed, payload);

    // Send masked Close(1000) and verify Close echo.
    let close_code = 1000u16.to_be_bytes();
    let close_frame = [0x88, 0x82, 0, 0, 0, 0, close_code[0], close_code[1]];
    stream.write_all(&close_frame).expect("send close");
    let mut close_hdr = [0u8; 2];
    stream.read_exact(&mut close_hdr).expect("read close echo header");
    assert_eq!(close_hdr[0], 0x88, "expected FIN|Close");
    let mut close_body = vec![0u8; close_hdr[1] as usize];
    stream.read_exact(&mut close_body).expect("read close echo payload");
    assert_eq!(close_body, close_code);
}

#[test]
fn smoke_tcp_client_junction() {
    let client_bin = ensure_example_built("tcp_client_junction");
    let daemon_bin = ensure_junctiond_built();
    let tmp = TempDir::new("junction");
    let cfg = write_tap_config(tmp.path(), "smkj0", "smk-junc", "192.0.2.2/24");
    let run_dir = tmp.path().join("run");
    fs::create_dir_all(&run_dir).unwrap();

    let daemon = Command::new(&daemon_bin)
        .args(["--config"])
        .arg(&cfg)
        .args(["--dir"])
        .arg(&run_dir)
        .args(["--control-cpus", "0"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn switch-junctiond");
    let _daemon_guard = ChildGuard::new(daemon);

    wait_and_configure_tap("smkj0", "192.0.2.1/24");
    let control_sock = run_dir.join("control.sock");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !control_sock.exists() {
        assert!(Instant::now() < deadline, "control.sock did not appear");
        thread::sleep(Duration::from_millis(25));
    }

    let listener = TcpListener::bind("0.0.0.0:0").expect("bind kernel tcp listener");
    let port = listener.local_addr().unwrap().port();
    let server = thread::spawn(move || {
        let (mut sock, _) = listener.accept().expect("accept tcp_client_junction");
        sock.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let mut buf = [0u8; 6];
        sock.read_exact(&mut buf).expect("read hello");
        assert_eq!(&buf, b"hello\n");
        sock.write_all(b"smoke-junc-ok\n").expect("write reply");
        sock.shutdown(std::net::Shutdown::Write).unwrap();
    });

    let output = Command::new(&client_bin)
        .arg(&control_sock)
        .arg(format!("192.0.2.1:{port}"))
        .output()
        .expect("run tcp_client_junction");
    server.join().expect("server thread");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "tcp_client_junction failed: stdout={stdout}\nstderr={stderr}");
    assert!(stdout.contains("smoke-junc-ok"), "missing server reply in stdout: {stdout}");
    assert!(stdout.contains("session finished"), "missing session finish in stdout: {stdout}");
}
