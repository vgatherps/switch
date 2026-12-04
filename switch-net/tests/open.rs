use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;

use switch_net::{Error, IpEndpoint, TcpStream, tcp};
use switch_test_kit::pair::BUDGET;
use switch_test_kit::with_eal;

mod support;
use support::{Mixed, Slot, LOCAL_PORT, PEER_PORT, local, local_at, net_ip, peer_endpoint, tcp_config, udp_config};

async fn first_poll<F: Future>(future: F, backend: support::Backend) -> F::Output {
    let mut future = pin!(future);
    poll_fn(|cx| match future.as_mut().poll(cx) {
        Poll::Ready(value) => Poll::Ready(value),
        Poll::Pending if matches!(backend, support::Backend::Junction) => Poll::Pending,
        Poll::Pending => panic!("opening error did not resolve on first poll"),
    }).await
}

/// `tcp_listen` on `LOCAL_PORT` with a backlog of 1, and its first `accept` in a task.
fn accept_one(mixed: &Mixed) -> Slot<Result<TcpStream, Error>> {
    let mut listener = mixed.handle().tcp_listen(tcp_config(), local(LOCAL_PORT), 1).unwrap();
    mixed.spawn(async move { listener.accept().await })
}

support::both_backends!(tcp_slots_full_on_first_poll_and_drop_releases_slot_conduit, tcp_slots_full_on_first_poll_and_drop_releases_slot_junction, |backend| {
    with_eal(|eal| {
        let mut mixed = Mixed::with_sockets(eal, ["ofsa", "ofsb"], 1, 1, backend);
        let held = mixed.handle().tcp_listen(tcp_config(), local(LOCAL_PORT), 1).unwrap();
        let failed = mixed.handle().tcp_connect(tcp_config(), peer_endpoint(PEER_PORT), local(LOCAL_PORT + 1));
        let slot = mixed.spawn(first_poll(failed, backend));
        mixed.rt.poll(0).unwrap();
        assert!(matches!(mixed.wait(&slot), Err(Error::SocketsFull)));
        drop(held);
        // Junction applies the drop asynchronously; a listen that succeeds proves the release.
        if matches!(backend, support::Backend::Conduit) {
            let replacement = mixed.handle().tcp_listen(tcp_config(), local(LOCAL_PORT), 1);
            assert!(replacement.is_ok(), "failed add leaked or drop retained the only TCP slot");
        }
        mixed.close();
    });
});

support::both_backends!(udp_port_in_use_on_first_poll_and_release_reopens_port_conduit, udp_port_in_use_on_first_poll_and_release_reopens_port_junction, |backend| {
    with_eal(|eal| {
        let mut mixed = Mixed::with_sockets(eal, ["ofua", "ofub"], 1, 2, backend);
        let held = support::bind(&mut mixed, udp_config(7000));
        let failed = mixed.handle().udp_bind(udp_config(7000));
        let slot = mixed.spawn(first_poll(failed, backend));
        mixed.rt.poll(0).unwrap();
        assert!(matches!(mixed.wait(&slot), Err(Error::PortInUse)));
        drop(held);
        // Immediate same-port rebind races the host's asynchronous close on junction.
        if matches!(backend, support::Backend::Conduit) {
            let first = support::bind(&mut mixed, udp_config(7000));
            let second = support::bind(&mut mixed, udp_config(7001));
            drop((first, second));
        }
        mixed.close();
    });
});

support::both_backends!(failed_connect_start_releases_only_socket_slot_conduit, failed_connect_start_releases_only_socket_slot_junction, |backend| {
    with_eal(|eal| {
        let mut mixed = Mixed::with_sockets(eal, ["ofca", "ofcb"], 1, 1, backend);
        let unowned = switch_net::Ipv4Address::new(10, 0, 0, 99);
        let failed = mixed.handle().tcp_connect(tcp_config(), peer_endpoint(PEER_PORT), local_at(unowned, LOCAL_PORT));
        let slot = mixed.spawn(first_poll(failed, backend));
        mixed.rt.poll(0).unwrap();
        assert!(matches!(mixed.wait(&slot), Err(Error::Unaddressable)));
        let slot = accept_one(&mixed);
        let peer = mixed.peer.add_tcp(tcp_config()).unwrap();
        mixed.peer.connect(&peer, IpEndpoint::new(net_ip().into(), LOCAL_PORT), PEER_PORT).unwrap();
        let stream = mixed.wait(&slot).expect("failed start leaked the only TCP slot");
        drop((stream, peer));
        mixed.close();
    });
});

// Port 0: owning the card, `tcp_listen` fails at the call; sharing a card, the daemon rejects
// the open and the first `accept` returns the error. Either way the only TCP slot is free again.
support::both_backends!(listen_error_releases_socket_conduit, listen_error_releases_socket_junction, |backend| {
    with_eal(|eal| {
        let mut mixed = Mixed::with_sockets(eal, ["oaea", "oaeb"], 1, 1, backend);
        match mixed.handle().tcp_listen(tcp_config(), local(0), 1) {
            Err(error) => {
                assert!(matches!(backend, support::Backend::Conduit), "sharing a card, the session checked the port");
                assert_eq!(error, Error::Unaddressable);
            }
            Ok(mut listener) => {
                assert!(matches!(backend, support::Backend::Junction), "owning the card, port 0 was accepted");
                let slot = mixed.spawn(async move { listener.accept().await.map(drop) });
                assert_eq!(mixed.wait(&slot), Err(Error::Unaddressable));
            }
        }
        let slot = accept_one(&mixed);
        let peer = mixed.peer.add_tcp(tcp_config()).unwrap();
        mixed.peer.connect(&peer, IpEndpoint::new(net_ip().into(), LOCAL_PORT), PEER_PORT).unwrap();
        let stream = mixed.wait(&slot).expect("failed accept kept the only TCP slot");
        drop((stream, peer));
        mixed.close();
    });
});

// Conduit-only: immediate same-port rebind races junction's asynchronous host close.
#[switch_test_support::pinned_test]
fn dropping_unpolled_binding_releases_udp_port() {
    let backend = support::Backend::Conduit;
    with_eal(|eal| {
        let mut mixed = Mixed::with_sockets(eal, ["odba", "odbb"], 1, 2, backend);
        let binding = mixed.handle().udp_bind(udp_config(7000));
        drop(binding);
        let socket = support::bind(&mut mixed, udp_config(7000));
        drop(socket);
        mixed.close();
    });
}

fn assert_cached_mss_after_reset(mixed: &mut Mixed, stream: switch_net::TcpStream, peer: dpdk_smoltcp::TcpHandle) {
    let (mut rx, tx) = stream.split();
    assert_eq!(tx.max_segment_payload(), Some(700));
    mixed.until(|m| m.peer.tcp(&peer).state() == tcp::State::Established);
    mixed.peer.abort(&peer);
    mixed.peer.turn(mixed.now, BUDGET).unwrap();
    mixed.to_net.forward();
    mixed.turn();
    let slot = mixed.spawn(async move {
        assert!(matches!(rx.recv().await, Err(Error::InvalidState)));
        rx
    });
    let rx = mixed.wait(&slot);
    assert_eq!(tx.max_segment_payload(), Some(700), "reset must not discard cached negotiated MSS");
    drop((rx, tx, peer));
}

support::both_backends!(connecting_caches_peer_negotiated_mss_across_reset_conduit, connecting_caches_peer_negotiated_mss_across_reset_junction, |backend| {
    with_eal(|eal| {
        let mut mixed = Mixed::new(eal, ["omca", "omcb"], backend);
        let peer = mixed.peer.add_tcp(tcp::Config { mss_cap: Some(700), ..tcp_config() }).unwrap();
        mixed.peer.listen(&peer, PEER_PORT).unwrap();
        let opening = mixed.handle().tcp_connect(tcp_config(), peer_endpoint(PEER_PORT), local(LOCAL_PORT));
        let slot = mixed.spawn(opening);
        let stream = mixed.wait(&slot).unwrap();
        assert_cached_mss_after_reset(&mut mixed, stream, peer);
        mixed.close();
    });
});

support::both_backends!(accepting_caches_peer_negotiated_mss_across_reset_conduit, accepting_caches_peer_negotiated_mss_across_reset_junction, |backend| {
    with_eal(|eal| {
        let mut mixed = Mixed::new(eal, ["omaa", "omab"], backend);
        let slot = accept_one(&mixed);
        let peer = mixed.peer.add_tcp(tcp::Config { mss_cap: Some(700), ..tcp_config() }).unwrap();
        mixed.peer.connect(&peer, IpEndpoint::new(net_ip().into(), LOCAL_PORT), PEER_PORT).unwrap();
        let stream = mixed.wait(&slot).unwrap();
        assert_cached_mss_after_reset(&mut mixed, stream, peer);
        mixed.close();
    });
});

support::both_backends!(accepting_already_closed_preserves_queued_data_without_mss_conduit, accepting_already_closed_preserves_queued_data_without_mss_junction, |backend| {
    with_eal(|eal| {
        let mut mixed = Mixed::new(eal, ["ocaa", "ocab"], backend);
        let mut listener = mixed.handle().tcp_listen(tcp_config(), local(LOCAL_PORT), 1).unwrap();
        let peer = mixed.peer.add_tcp(tcp_config()).unwrap();
        mixed.peer.connect(&peer, IpEndpoint::new(net_ip().into(), LOCAL_PORT), PEER_PORT).unwrap();
        // No accept task exists while the connection opens, receives data, and closes.
        mixed.until(|m| m.peer.tcp(&peer).state() == tcp::State::Established);
        support::peer_send(&mut mixed, &peer, b"before reset");
        mixed.until(|m| m.peer.tcp(&peer).send_queue() == 0);
        mixed.peer.abort(&peer);
        mixed.peer.turn(mixed.now, BUDGET).unwrap();
        assert!(mixed.to_net.forward() >= 1, "reset did not leave the peer");
        mixed.turn();
        if matches!(backend, support::Backend::Junction) {
            mixed.until(|m| m.net.tcp_reset_by_peer());
        }
        let slot = mixed.spawn(async move { first_poll(listener.accept(), backend).await });
        mixed.rt.poll(0).unwrap();
        let stream = mixed.wait(&slot).expect("accept must preserve an already closed stream");
        let (mut rx, tx) = stream.split();
        assert_eq!(tx.max_segment_payload(), None);
        let slot = mixed.spawn(async move {
            let frame = rx.recv().await.expect("queued data survives reset");
            assert_eq!(frame.payload(), b"before reset");
            assert!(matches!(rx.recv().await, Err(Error::InvalidState)));
            (rx, frame)
        });
        let (rx, frame) = mixed.wait(&slot);
        drop((rx, tx, frame, peer));
        mixed.close();
    });
});

#[switch_test_support::pinned_test]
fn remote_teardown_rejects_retained_tx_and_rx_frames() {
    with_eal(|eal| {
        let mut mixed = Mixed::new(eal, ["olka", "olkb"], support::Backend::Junction);
        let handle = mixed.handle();
        let slot = mixed.spawn(async move { handle.tx_frame().await });
        let frame = mixed.wait(&slot);
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            mixed.net.assert_remote_frames_returned();
        })).is_err(), "a retained TX frame escaped the teardown check");
        drop(frame);
        mixed.net.assert_remote_frames_returned();

        let (mut stream, peer) = support::connect(&mut mixed, LOCAL_PORT);
        support::peer_send(&mut mixed, &peer, b"retained");
        let slot = mixed.spawn(async move {
            let frame = stream.recv().await.unwrap();
            (stream, frame)
        });
        let (stream, frame) = mixed.wait(&slot);
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            mixed.net.assert_remote_frames_returned();
        })).is_err(), "a retained RX frame escaped the teardown check");
        drop(frame);
        mixed.net.assert_remote_frames_returned();
        drop((stream, peer));
        mixed.close();
    });
}

#[test]
fn config_defaults_and_presets() {
    let net_cfg = switch_net::NetConfig::default();
    assert_eq!(net_cfg.ingress_budget, switch_net::DEFAULT_INGRESS_BUDGET);
    let remote_cfg = switch_net::RemoteConfig::default();
    assert_eq!(remote_cfg.tx_frames, switch_net::DEFAULT_TX_FRAMES);
    let for_tcp = switch_net::RemoteConfig::for_tcp(&tcp_config(), 1500);
    assert!(for_tcp.tx_frames >= 6);
}

// `local.port == 0` picks distinct unused ephemeral ports automatically across both backends.
support::both_backends!(ephemeral_local_port_connects_concurrent_streams_conduit, ephemeral_local_port_connects_concurrent_streams_junction, |backend| {
    with_eal(|eal| {
        let mut mixed = Mixed::with_sockets(eal, ["epha", "ephb"], 2, 0, backend);
        let peer1 = mixed.peer.add_tcp(tcp_config()).unwrap();
        let peer2 = mixed.peer.add_tcp(tcp_config()).unwrap();
        mixed.peer.listen(&peer1, PEER_PORT).unwrap();
        mixed.peer.listen(&peer2, PEER_PORT).unwrap();

        let c1 = mixed.handle().tcp_connect(tcp_config(), peer_endpoint(PEER_PORT), local(0));
        let c2 = mixed.handle().tcp_connect(tcp_config(), peer_endpoint(PEER_PORT), local(0));
        let s1 = mixed.spawn(c1);
        let s2 = mixed.spawn(c2);
        let stream1 = mixed.wait(&s1).expect("first ephemeral connect");
        let stream2 = mixed.wait(&s2).expect("second ephemeral connect");
        mixed.until(|m| {
            m.peer.tcp(&peer1).state() == tcp::State::Established
                && m.peer.tcp(&peer2).state() == tcp::State::Established
        });
        let p1 = mixed.peer.tcp(&peer1).remote_endpoint().unwrap().port;
        let p2 = mixed.peer.tcp(&peer2).remote_endpoint().unwrap().port;
        assert!(p1 >= 49152 && p2 >= 49152 && p1 != p2, "expected distinct ephemeral ports, got {p1} and {p2}");

        // Non-blocking try_recv / try_room / try_tx_frame sanity check on open stream.
        let (mut rx, tx) = stream1.split();
        assert!(matches!(rx.try_recv(), Ok(None)));
        assert!(matches!(tx.try_room(64), Poll::Ready(Ok(()))));
        assert!(!tx.is_delivered());
        assert!(mixed.handle().try_tx_frame().is_some());

        drop((rx, tx, stream2, peer1, peer2));
        mixed.close();
    });
});

// `Net::close` rejects while a handle is alive (`CloseError::InUse`) and tears down cleanly once dropped.
#[switch_test_support::pinned_test]
fn net_close_reports_in_use_and_closes_cleanly() {
    use std::time::Duration;
    with_eal(|eal| {
        let mut fixtures = [
            switch_test_kit::ring_port::RingPort::new("clsa", 16, 16),
            switch_test_kit::ring_port::RingPort::new("clsb", 16, 16),
        ];
        let stack_cfg = dpdk_smoltcp::StackConfig {
            max_sockets: 1,
            max_udp_sockets: 0,
            ..switch_test_kit::pair::config(switch_test_kit::pair::Side::A)
        };
        let mut port_cfg = fixtures[0].config();
        let rx_res = dpdk_smoltcp::rx_reserve(
            port_cfg.rx_descriptors,
            port_cfg.rx_burst,
            stack_cfg.rx_staging,
            port_cfg.rx_pool.cache_size,
        );
        port_cfg.rx_pool.count = u32::try_from(rx_res + 32).unwrap();
        let tx_res = dpdk_smoltcp::frame_reserve(port_cfg.tx_descriptors, stack_cfg.tx_pending);
        port_cfg.frame_pool.count = u32::try_from(tx_res + 32).unwrap();
        let port = fixtures[0].open_with(eal, port_cfg);
        let stack = dpdk_smoltcp::Stack::new(port, stack_cfg, switch_test_kit::pair::T0).ok().unwrap();
        let net = switch_net::Net::new(stack, switch_net::NetConfig::default());
        let handle = net.handle();
        let net = match net.close(Duration::from_secs(1)) {
            Err(switch_net::CloseError::InUse(net)) => net,
            other => panic!("expected InUse, got {other:?}"),
        };
        drop(handle);
        net.close(Duration::from_secs(1)).expect("close after dropping handle");
        for f in fixtures.iter_mut() {
            f.drain();
        }
        for f in fixtures {
            f.close();
        }
    });
}

