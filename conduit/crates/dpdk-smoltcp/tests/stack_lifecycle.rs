mod handles {
    use switch_test_kit::pair::{
        self, establish, segment, tcp_socket_sized, App, Dir, Pair, Side, CLIENT_PORT,
        SERVER_PORT, T0,
    };
    use switch_test_kit::with_eal;
    use dpdk_smoltcp::smoltcp::socket::tcp::State;
    use dpdk_smoltcp::smoltcp::time::Duration;
    use dpdk_smoltcp::smoltcp::wire::{
        EthernetFrame, EthernetProtocol, IpEndpoint, IpProtocol, Ipv4Packet, TcpControl, TcpRepr,
        UdpPacket,
    };
    use dpdk_smoltcp::{
        frame_reserve, rx_reserve, AddTcpError, Eal, Stack, TcpHandle, UdpConfig,
    };

    type Frames = Vec<(Dir, Vec<u8>)>;

    fn new_pair(eal: &Eal, names: [&str; 2]) -> Pair {
        let configs = [pair::config(Side::A), pair::config(Side::B)];
        Pair::with_ports(eal, names, configs, T0, 16, |side, port| {
            let reserve = rx_reserve(
                port.rx_descriptors,
                port.rx_burst,
                configs[side.index()].rx_staging,
                port.rx_pool.cache_size,
            );
            // One 4096-byte socket's six RX frames beyond the reserve.
            port.rx_pool.count = u32::try_from(reserve + 6).unwrap();
        })
    }

    fn tcp_segments(frames: &Frames, side: Side) -> impl Iterator<Item = TcpRepr<'_>> {
        frames.iter().filter_map(move |(dir, bytes)| {
            if *dir != side.dir() {
                return None;
            }
            let eth = EthernetFrame::new_checked(bytes.as_slice()).unwrap();
            if eth.ethertype() != EthernetProtocol::Ipv4 {
                return None;
            }
            let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
            if ip.next_header() != IpProtocol::Tcp {
                return None;
            }
            Some(segment(bytes, side))
        })
    }

    fn count(frames: &Frames, side: Side, control: TcpControl) -> usize {
        tcp_segments(frames, side)
            .filter(|tcp| tcp.control == control)
            .count()
    }

    fn round(pair: &mut Pair, frames: &mut Frames) {
        pair.round(|dir, bytes| frames.push((dir, bytes.to_vec())));
    }

    fn until_control(pair: &mut Pair, frames: &mut Frames, side: Side, control: TcpControl) {
        for _ in 0..32 {
            round(pair, frames);
            if count(frames, side, control) > 0 {
                return;
            }
        }
        panic!("no {control:?} from {side:?}");
    }

    fn assert_full(stack: &mut Stack) {
        assert!(matches!(
            stack.add_tcp(tcp_socket_sized(4096)),
            Err(AddTcpError::SocketsFull(config)) if config == tcp_socket_sized(4096)
        ));
    }

    fn add_after_close(stack: &mut Stack) -> TcpHandle {
        let handle = stack.add_tcp(tcp_socket_sized(4096)).unwrap();
        assert_eq!(stack.tcp(&handle).state(), State::Closed);
        assert_eq!(stack.tcp(&handle).remote_endpoint(), None);
        handle
    }

    fn endpoint(side: Side, port: u16) -> IpEndpoint {
        IpEndpoint::new(side.ip().into(), port)
    }

    fn connect_pair(eal: &Eal, names: [&str; 2]) -> Pair {
        let configs = [Side::A, Side::B].map(|side| {
            let mut config = pair::config(side);
            config.max_sockets = 3;
            config
        });
        Pair::with_ports(eal, names, configs, T0, 16, |side, port| {
            let reserve = rx_reserve(
                port.rx_descriptors,
                port.rx_burst,
                configs[side.index()].rx_staging,
                port.rx_pool.cache_size,
            );
            // Three 4096-byte sockets' six RX and six TX frames each.
            port.rx_pool.count = u32::try_from(reserve + 18).unwrap();
            port.frame_pool.count = u32::try_from(
                frame_reserve(port.tx_descriptors, configs[side.index()].tx_pending) + 18,
            )
            .unwrap();
        })
    }

    #[switch_test_support::pinned_test]
    fn connect_rejects_time_wait_tuple_until_expiry() {
        with_eal(|eal| {
            for orphaned in [false, true] {
                let mut pair = connect_pair(eal, ["h_tupa", "h_tupb"]);
                let ([a, b], _) = establish(&mut pair, Side::A);
                pair.b.tcp_mut(&b).set_ack_delay(None);
                pair.a.close(&a);
                let mut frames = Vec::new();
                until_control(&mut pair, &mut frames, Side::A, TcpControl::Fin);
                pair.b.close(&b);
                pair.drive(
                    |_, _| {},
                    |a_stack, b_stack| {
                        if a_stack.tcp(&a).state() == State::TimeWait
                            && b_stack.tcp(&b).state() == State::Closed
                        {
                            App::Done
                        } else {
                            App::Idle
                        }
                    },
                );
                let closed_at = pair.now();
                let owned = if orphaned {
                    drop(a);
                    None
                } else {
                    Some(a)
                };
                let replacement = pair.a.add_tcp(tcp_socket_sized(4096)).unwrap();
                let remote = endpoint(Side::B, SERVER_PORT);
                let error = pair.a
                    .connect(&replacement, remote, CLIENT_PORT)
                    .expect_err("TIME-WAIT tuple must reject connect");
                assert_eq!(error.to_string(), "address in use");
                assert_eq!(pair.a.tcp(&replacement).state(), State::Closed);
                assert_eq!(pair.a.tcp(&replacement).local_endpoint(), None);
                assert_eq!(pair.a.tcp(&replacement).remote_endpoint(), None);
                let different = pair.a.add_tcp(tcp_socket_sized(4096)).unwrap();
                pair.a.connect(&different, remote, CLIENT_PORT + 1).unwrap();
                pair.a.remove_tcp(different);
                pair.round_at(closed_at + Duration::from_secs(11), |_, _| {});
                if let Some(a) = owned {
                    assert_eq!(pair.a.tcp(&a).state(), State::Closed);
                    pair.a.remove_tcp(a);
                }
                pair.b.listen(&b, SERVER_PORT).unwrap();
                pair.a.connect(&replacement, remote, CLIENT_PORT).unwrap();
                pair.drive(
                    |_, _| {},
                    |a_stack, b_stack| {
                        if a_stack.tcp(&replacement).state() == State::Established
                            && b_stack.tcp(&b).state() == State::Established
                        {
                            App::Done
                        } else {
                            App::Idle
                        }
                    },
                );
                pair.a.tcp_mut(&replacement).send_slice(b"reused").unwrap();
                pair.drive(
                    |_, _| {},
                    |_, b_stack| {
                        if b_stack.tcp(&b).can_recv() {
                            App::Done
                        } else {
                            App::Idle
                        }
                    },
                );
                assert_eq!(pair::drain_bytes(pair.b.tcp_mut(&b)).unwrap(), b"reused");
                pair.a.remove_tcp(replacement);
                pair.b.remove_tcp(b);
                pair.close();
            }
        });
    }

    #[switch_test_support::pinned_test]
    fn drop_established_sends_fin_and_frees_slot_after_close() {
        with_eal(|eal| {
            let mut pair = new_pair(eal, ["h_fina", "h_finb"]);
            let ([a, b], _) = establish(&mut pair, Side::A);
            pair.b.tcp_mut(&b).set_ack_delay(None);
            let mut frames = Vec::new();
            drop(a);
            assert_full(&mut pair.a);
            until_control(&mut pair, &mut frames, Side::A, TcpControl::Fin);
            assert_eq!(count(&frames, Side::A, TcpControl::Fin), 1);
            assert_eq!(count(&frames, Side::A, TcpControl::Rst), 0);
            assert_eq!(pair.b.tcp(&b).state(), State::CloseWait);
            assert_full(&mut pair.a);
            pair.b.close(&b);
            until_control(&mut pair, &mut frames, Side::B, TcpControl::Fin);
            assert_eq!(pair.b.tcp(&b).state(), State::LastAck);
            assert_full(&mut pair.a);
            pair.drive(
                |dir, bytes| frames.push((dir, bytes.to_vec())),
                |_, b_stack| {
                    if b_stack.tcp(&b).state() == State::Closed {
                        App::Done
                    } else {
                        App::Idle
                    }
                },
            );
            assert_eq!(count(&frames, Side::B, TcpControl::Fin), 1);
            assert!(tcp_segments(&frames, Side::A).any(|tcp| {
                tcp.control == TcpControl::None && tcp.ack_number.is_some()
            }));
            assert_full(&mut pair.a);
            let closed_at = pair.now();
            pair.round_at(closed_at + Duration::from_secs(9), |dir, bytes| {
                frames.push((dir, bytes.to_vec()));
            });
            assert_full(&mut pair.a);
            pair.round_at(closed_at + Duration::from_secs(11), |dir, bytes| {
                frames.push((dir, bytes.to_vec()));
            });
            let _replacement = add_after_close(&mut pair.a);
            assert_eq!(count(&frames, Side::A, TcpControl::Fin), 1);
            assert_eq!(count(&frames, Side::A, TcpControl::Rst), 0);
            pair.b.remove_tcp(b);
            let _b_replacement = add_after_close(&mut pair.b);
            pair.close();
        });
    }

    #[switch_test_support::pinned_test]
    fn drop_with_unread_data_sends_rst() {
        with_eal(|eal| {
            let mut pair = new_pair(eal, ["h_reada", "h_readb"]);
            let ([a, b], _) = establish(&mut pair, Side::A);
            pair.a.tcp_mut(&a).set_ack_delay(None);
            let idle = pair.in_use()[0].0;
            pair.b.tcp_mut(&b).send_slice(b"unread").unwrap();
            let mut frames = Vec::new();
            pair.drive(
                |dir, bytes| frames.push((dir, bytes.to_vec())),
                |a_stack, _| {
                    if a_stack.tcp(&a).recv_queue() == 6 {
                        App::Done
                    } else {
                        App::Idle
                    }
                },
            );
            assert!(tcp_segments(&frames, Side::B).any(|tcp| tcp.payload == b"unread"));
            assert_eq!(pair.in_use()[0].0, idle.checked_add(1).unwrap());
            frames.clear();
            drop(a);
            assert_full(&mut pair.a);
            until_control(&mut pair, &mut frames, Side::A, TcpControl::Rst);
            assert_eq!(count(&frames, Side::A, TcpControl::Rst), 1);
            assert_eq!(count(&frames, Side::A, TcpControl::Fin), 0);
            assert_eq!(pair.b.tcp(&b).state(), State::Closed);
            assert_eq!(pair.in_use()[0].0, idle);
            let _replacement = add_after_close(&mut pair.a);
            pair.close();
        });
    }

    #[switch_test_support::pinned_test]
    fn orphan_fin_wait_2_times_out() {
        with_eal(|eal| {
            let mut pair = new_pair(eal, ["h_timea", "h_timeb"]);
            let ([a, b], _) = establish(&mut pair, Side::A);
            pair.b.tcp_mut(&b).set_ack_delay(None);
            let mut frames = Vec::new();
            drop(a);
            until_control(&mut pair, &mut frames, Side::A, TcpControl::Fin);
            assert_eq!(pair.b.tcp(&b).state(), State::CloseWait);
            round(&mut pair, &mut frames);
            let acked_at = pair.now();
            let fin = tcp_segments(&frames, Side::A)
                .find(|tcp| tcp.control == TcpControl::Fin)
                .unwrap();
            assert!(tcp_segments(&frames, Side::B).any(|tcp| {
                tcp.control == TcpControl::None && tcp.ack_number == Some(fin.seq_number + 1)
            }));
            assert_full(&mut pair.a);
            pair.round_at(acked_at + Duration::from_secs(59), |dir, bytes| {
                frames.push((dir, bytes.to_vec()));
            });
            assert_full(&mut pair.a);
            pair.round_at(acked_at + Duration::from_secs(60), |dir, bytes| {
                frames.push((dir, bytes.to_vec()));
            });
            let _replacement = add_after_close(&mut pair.a);
            assert_eq!(pair.b.tcp(&b).state(), State::CloseWait);
            assert_eq!(count(&frames, Side::A, TcpControl::Fin), 1);
            assert_eq!(count(&frames, Side::A, TcpControl::Rst), 0);
            pair.close();
        });
    }

    const UDP_PORT: u16 = 1234;

    fn udp_config(rx_queue: usize) -> UdpConfig {
        UdpConfig {
            port: UDP_PORT,
            local_addr: None,
            rx_queue,
            tx_checksum: true,
            broadcast: false,
        }
    }

    fn udp_payloads(frames: &Frames, side: Side) -> Vec<Vec<u8>> {
        frames.iter().filter_map(|(dir, bytes)| {
            if *dir != side.dir() {
                return None;
            }
            let eth = EthernetFrame::new_checked(bytes.as_slice()).unwrap();
            if eth.ethertype() != EthernetProtocol::Ipv4 {
                return None;
            }
            let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
            if ip.next_header() != IpProtocol::Udp {
                return None;
            }
            let udp = UdpPacket::new_checked(ip.payload()).unwrap();
            assert_eq!((udp.src_port(), udp.dst_port()), (UDP_PORT, UDP_PORT));
            assert!(udp.verify_checksum(&side.ip().into(), &side.other().ip().into()));
            Some(udp.payload().to_vec())
        }).collect()
    }

    #[switch_test_support::pinned_test]
    fn udp_drop_frees_port() {
        with_eal(|eal| {
            let configs = [Side::A, Side::B].map(|side| dpdk_smoltcp::StackConfig {
                max_udp_sockets: 2,
                ..pair::config(side)
            });
            let mut pair = Pair::with_ports(eal, ["h_udpa", "h_udpb"], configs, T0, 16, |side, port| {
                let reserve = rx_reserve(
                    port.rx_descriptors,
                    port.rx_burst,
                    configs[side.index()].rx_staging,
                    port.rx_pool.cache_size,
                );
                port.rx_pool.count = u32::try_from(reserve.checked_add(2).unwrap()).unwrap();
            });
            let a = pair.a.add_udp(udp_config(2)).unwrap();
            let b = pair.b.add_udp(udp_config(2)).unwrap();
            let mut frames = Vec::new();
            assert_eq!(pair.b.udp_send(&b, Some(endpoint(Side::A, UDP_PORT)), b"held"),
                       Err(dpdk_smoltcp::UdpSendError::NeighborPending));
            round(&mut pair, &mut frames);
            round(&mut pair, &mut frames);
            let idle = pair.in_use()[0].0;
            pair.b.udp_send(&b, Some(endpoint(Side::A, UDP_PORT)), b"held").unwrap();
            pair.b.udp_send(&b, Some(endpoint(Side::A, UDP_PORT)), b"queued").unwrap();
            round(&mut pair, &mut frames);
            round(&mut pair, &mut frames);
            assert_eq!(udp_payloads(&frames, Side::B), [b"held".to_vec(), b"queued".to_vec()]);
            assert_eq!(pair.a.udp(&a).rx_queued(), 2);
            assert_eq!(pair.in_use()[0].0, idle.checked_add(2).unwrap());
            let held = pair.a.udp_mut(&a).recv().unwrap();
            assert_eq!(held.payload(), b"held");
            drop(a);
            let replacement = pair.a.add_udp(udp_config(1)).unwrap();
            assert_eq!(pair.a.udp(&replacement).rx_queued(), 0);
            assert_eq!(pair.in_use()[0].0, idle.checked_add(1).unwrap());
            assert_eq!(held.src(), endpoint(Side::B, UDP_PORT));
            assert_eq!(held.payload(), b"held");
            pair.a.remove_udp(replacement);
            // The held datagram does not stop a new socket from being added.
            let other = pair.a.add_udp(udp_config(2)).unwrap();
            pair.a.remove_udp(other);
            drop(held);
            assert_eq!(pair.in_use()[0].0, idle);
            let replacement = pair.a.add_udp(udp_config(2)).unwrap();
            frames.clear();
            pair.b.udp_send(&b, Some(endpoint(Side::A, UDP_PORT)), b"new binding").unwrap();
            round(&mut pair, &mut frames);
            round(&mut pair, &mut frames);
            assert_eq!(udp_payloads(&frames, Side::B), [b"new binding".to_vec()]);
            let received = pair.a.udp_mut(&replacement).recv().unwrap();
            assert_eq!(received.payload(), b"new binding");
            drop(received);
            assert_eq!(pair.in_use()[0].0, idle);
            pair.close();
        });
    }

    #[switch_test_support::pinned_test]
    fn stack_drop_with_live_sockets_returns_mbufs() {
        with_eal(|eal| {
            let configs = [Side::A, Side::B].map(|side| dpdk_smoltcp::StackConfig {
                max_udp_sockets: 1,
                ..pair::config(side)
            });
            let mut pair = Pair::with_ports(eal, ["h_livea", "h_liveb"], configs, T0, 16, |side, port| {
                let reserve = rx_reserve(
                    port.rx_descriptors,
                    port.rx_burst,
                    configs[side.index()].rx_staging,
                    port.rx_pool.cache_size,
                );
                port.rx_pool.count = u32::try_from(reserve + 6 + 2).unwrap();
            });
            let ([a, b], _) = establish(&mut pair, Side::A);
            let udp_a = pair.a.add_udp(udp_config(2)).unwrap();
            let udp_b = pair.b.add_udp(udp_config(2)).unwrap();
            pair.a.tcp_mut(&a).set_ack_delay(None);
            pair.b.tcp_mut(&b).set_ack_delay(None);
            let idle = pair.in_use().map(|(rx, _)| rx);
            pair.a.tcp_mut(&a).send_slice(b"tcp A").unwrap();
            pair.b.tcp_mut(&b).send_slice(b"tcp B").unwrap();
            pair.a.udp_send(&udp_a, Some(endpoint(Side::B, UDP_PORT)), b"udp A").unwrap();
            pair.b.udp_send(&udp_b, Some(endpoint(Side::A, UDP_PORT)), b"udp B").unwrap();
            let mut frames = Vec::new();
            pair.drive(
                |dir, bytes| frames.push((dir, bytes.to_vec())),
                |a_stack, b_stack| {
                    if a_stack.tcp(&a).recv_queue() == 5
                        && b_stack.tcp(&b).recv_queue() == 5
                        && a_stack.udp(&udp_a).rx_queued() == 1
                        && b_stack.udp(&udp_b).rx_queued() == 1
                        && a_stack.tcp(&a).send_queue() == 0
                        && b_stack.tcp(&b).send_queue() == 0
                    {
                        App::Done
                    } else {
                        App::Idle
                    }
                },
            );
            assert!(tcp_segments(&frames, Side::A).any(|tcp| tcp.payload == b"tcp A"));
            assert!(tcp_segments(&frames, Side::B).any(|tcp| tcp.payload == b"tcp B"));
            assert_eq!(udp_payloads(&frames, Side::A), [b"udp A".to_vec()]);
            assert_eq!(udp_payloads(&frames, Side::B), [b"udp B".to_vec()]);
            assert_eq!(
                pair.in_use().map(|(rx, _)| rx),
                idle.map(|rx| rx.checked_add(2).unwrap())
            );
            assert_full(&mut pair.a);
            assert_full(&mut pair.b);
            pair.close();
            drop((a, b, udp_a, udp_b));
        });
    }

    #[switch_test_support::pinned_test]
    fn reconnect_loop_one_slot() {
        with_eal(|eal| {
            let mut pair = new_pair(eal, ["h_loopa", "h_loopb"]);
            for _ in 0..5 {
                let a = pair.a.add_tcp(tcp_socket_sized(4096)).unwrap();
                pair.a.connect(&a, endpoint(Side::B, SERVER_PORT), CLIENT_PORT).unwrap();
                let mut frames = Vec::new();
                pair.drive(
                    |dir, bytes| frames.push((dir, bytes.to_vec())),
                    |a_stack, _| {
                        if a_stack.tcp(&a).state() == State::Closed {
                            App::Done
                        } else {
                            App::Idle
                        }
                    },
                );
                assert_eq!(count(&frames, Side::A, TcpControl::Syn), 1);
                assert_eq!(count(&frames, Side::B, TcpControl::Rst), 1);
                assert_eq!(pair.a.tcp(&a).remote_endpoint(), None);
                drop(a);
            }
            for _ in 0..3 {
                let ([a, b], _) = establish(&mut pair, Side::A);
                pair.b.tcp_mut(&b).set_ack_delay(None);
                let mut frames = Vec::new();
                drop(a);
                assert_full(&mut pair.a);
                until_control(&mut pair, &mut frames, Side::A, TcpControl::Fin);
                assert_eq!(pair.b.tcp(&b).state(), State::CloseWait);
                pair.b.close(&b);
                pair.drive(
                    |dir, bytes| frames.push((dir, bytes.to_vec())),
                    |_, b_stack| {
                        if b_stack.tcp(&b).state() == State::Closed {
                            App::Done
                        } else {
                            App::Idle
                        }
                    },
                );
                assert_eq!(count(&frames, Side::A, TcpControl::Fin), 1);
                assert_eq!(count(&frames, Side::B, TcpControl::Fin), 1);
                assert_eq!(count(&frames, Side::A, TcpControl::Rst), 0);
                assert_full(&mut pair.a);
                let closed_at = pair.now();
                pair.round_at(closed_at + Duration::from_secs(11), |dir, bytes| {
                    frames.push((dir, bytes.to_vec()));
                });
                let replacement = add_after_close(&mut pair.a);
                assert_eq!(count(&frames, Side::A, TcpControl::Fin), 1);
                assert_eq!(count(&frames, Side::A, TcpControl::Rst), 0);
                pair.a.remove_tcp(replacement);
                pair.b.remove_tcp(b);
            }
            let _replacement = add_after_close(&mut pair.a);
            pair.close();
        });
    }

}

mod identity {
    // Connect, listen, close and abort through the Stack: each takes effect in the call,
    // before any poll.

    use dpdk_smoltcp::smoltcp::socket::tcp::{ConnectError, State};
    use dpdk_smoltcp::smoltcp::wire::{EthernetFrame, EthernetProtocol, IpEndpoint, Ipv4Address, TcpControl};
    use dpdk_smoltcp::Eal;

    use switch_test_kit::pair::{
        config, establish, segment, tcp_socket_sized, Dir, Pair, Side, CLIENT_PORT, SERVER_PORT, T0,
    };
    use switch_test_kit::with_eal;

    /// Two sockets per Stack.
    fn pair(eal: &Eal, names: [&str; 2]) -> Pair {
        let configs = [Side::A, Side::B].map(|side| dpdk_smoltcp::StackConfig { max_sockets: 2, ..config(side) });
        Pair::new(eal, names, configs, T0)
    }

    /// Control, source port and destination port of every TCP segment one round delivers.
    fn round(pair: &mut Pair) -> Vec<(Dir, TcpControl, u16, u16)> {
        let mut seen = Vec::new();
        pair.round(|dir, frame| {
            if EthernetFrame::new_checked(frame).unwrap().ethertype() != EthernetProtocol::Ipv4 {
                return;
            }
            let side = if dir == Dir::AToB { Side::A } else { Side::B };
            let tcp = segment(frame, side);
            seen.push((dir, tcp.control, tcp.src_port, tcp.dst_port));
        });
        seen
    }

    fn server() -> IpEndpoint {
        IpEndpoint::new(Side::B.ip().into(), SERVER_PORT)
    }

    #[switch_test_support::pinned_test]
    fn failed_connect_changes_nothing() {
        with_eal(|eal| {
            let mut pair = pair(eal, ["ida", "idb"]);
            let (_handles, _) = establish(&mut pair, Side::A);
            let other = pair.a.add_tcp(tcp_socket_sized(4096)).unwrap();
            let poll_at = pair.a.poll_at();
            let unowned = (Ipv4Address::new(10, 9, 9, 9), CLIENT_PORT + 1);
            assert_eq!(pair.a.connect(&other, server(), unowned), Err(ConnectError::Unaddressable));
            assert_eq!(pair.a.connect(&other, server(), CLIENT_PORT), Err(ConnectError::AddressInUse));
            let socket = pair.a.tcp(&other);
            assert_eq!(socket.state(), State::Closed);
            assert_eq!((socket.local_endpoint(), socket.remote_endpoint()), (None, None));
            assert_eq!(pair.a.poll_at(), poll_at);
            assert_eq!(round(&mut pair), []);
            pair.close();
        });
    }

    #[switch_test_support::pinned_test]
    fn abort_then_reconnect_same_tuple_before_any_poll() {
        with_eal(|eal| {
            let mut pair = pair(eal, ["ide", "idf"]);
            let ([client, _server], _) = establish(&mut pair, Side::A);
            pair.a.abort(&client);
            pair.a.connect(&client, server(), CLIENT_PORT).unwrap();
            assert_eq!(pair.a.tcp(&client).state(), State::SynSent);
            assert_eq!(
                round(&mut pair),
                [
                    (Dir::AToB, TcpControl::Syn, CLIENT_PORT, SERVER_PORT),
                    (Dir::BToA, TcpControl::None, SERVER_PORT, CLIENT_PORT),
                ]
            );
            assert_eq!(pair.a.tcp(&client).state(), State::SynSent);
            pair.close();
        });
    }

    #[switch_test_support::pinned_test]
    fn closed_listener_takes_no_syn() {
        with_eal(|eal| {
            let mut pair = pair(eal, ["idg", "idh"]);
            let listener = pair.b.add_tcp(tcp_socket_sized(4096)).unwrap();
            pair.b.listen(&listener, SERVER_PORT).unwrap();
            pair.b.close(&listener);
            assert_eq!(pair.b.tcp(&listener).state(), State::Closed);
            let client = pair.a.add_tcp(tcp_socket_sized(4096)).unwrap();
            pair.a.connect(&client, server(), CLIENT_PORT).unwrap();
            let mut seen = Vec::new();
            for _ in 0..4 {
                seen.extend(round(&mut pair));
            }
            assert_eq!(
                seen,
                [
                    (Dir::AToB, TcpControl::Syn, CLIENT_PORT, SERVER_PORT),
                    (Dir::BToA, TcpControl::Rst, SERVER_PORT, CLIENT_PORT),
                ]
            );
            assert_eq!(pair.a.tcp(&client).state(), State::Closed);
            assert_eq!(pair.b.tcp(&listener).state(), State::Closed);
            pair.close();
        });
    }

}

mod neighbors {
    use switch_test_kit::pair::drain_bytes;
    use switch_test_kit::many;
    use switch_test_kit::pair::{self, pool_count, tcp_socket_sized, windows, Pair, Side, T0};
    use switch_test_kit::peers;
    use switch_test_kit::ring_port::{arp, RingPort};
    use switch_test_kit::with_eal;
    use dpdk_smoltcp::smoltcp::phy::ChecksumCapabilities;
    use dpdk_smoltcp::smoltcp::time::Duration;
    use dpdk_smoltcp::smoltcp::wire::{
        ArpOperation, EthernetAddress, EthernetFrame, EthernetProtocol, IpProtocol, Ipv4Cidr,
        Ipv4Address, Ipv4Packet, Ipv4Repr, TcpPacket, TcpRepr,
    };
    use dpdk_smoltcp::{frame_reserve, rx_reserve};
    use dpdk_smoltcp::{Eal, Stack, StackConfig, StackError};

    fn request(ip: Ipv4Address) -> Vec<u8> {
        arp(
            ArpOperation::Request,
            EthernetAddress::BROADCAST,
            (Side::A.mac(), Side::A.ip()),
            (EthernetAddress::BROADCAST, ip),
        )
    }

    fn reply(ip: Ipv4Address, mac: EthernetAddress) -> Vec<u8> {
        arp(
            ArpOperation::Reply,
            Side::A.mac(),
            (mac, ip),
            (Side::A.mac(), Side::A.ip()),
        )
    }

    fn reconnect(eal: &Eal, p: usize, neighbor_capacity: usize) -> [(usize, Duration, usize); 2] {
        let names = [format!("peers{p}a"), format!("peers{p}b")];
        let configs = [
            StackConfig {
                max_udp_sockets: 0,
                ipv4: Ipv4Cidr::new(Side::A.ip(), 16),
                neighbor_capacity,
                ..many::config(Side::A, p)
            },
            many::config(Side::B, 1),
        ];
        let mut pair = Pair::with_ports(
            eal,
            [&names[0], &names[1]],
            configs,
            T0,
            64,
            |side, port| {
                port.rx_burst = 32;
                let full = windows(port.mtu, std::iter::repeat_n(256, if side == Side::A { p } else { 0 }));
                let reserve =
                    rx_reserve(port.rx_descriptors, port.rx_burst, configs[side.index()].rx_staging, port.rx_pool.cache_size);
                port.rx_pool.count = pool_count(reserve, full);
                port.frame_pool.count =
                    pool_count(frame_reserve(port.tx_descriptors, configs[side.index()].tx_pending), full);
                port.tx_pool.count = 127;
            },
        );
        let handles: Vec<_> = (0..p)
            .map(|_| pair.a.add_tcp(tcp_socket_sized(256)).unwrap())
            .collect();
        let mut now = pair.now();
        let first = peers::connect_all(&mut pair, &handles, &mut now);
        let second = peers::connect_all(&mut pair, &handles, &mut now);
        assert_eq!(pair.close(), 0);
        [first, second]
    }

    #[switch_test_support::pinned_test]
    fn neighbor_capacity_bounds_the_cache() {
        with_eal(|eal| {
            let [first, second] = reconnect(eal, 5, 4);
            // Four requests fill the cache with unanswered addresses; the fifth peer
            // evicts the oldest pending entry instead of waiting, so one peer is asked
            // twice.
            assert_eq!(first.0, 6);
            assert!(second.0 >= 1);
        });
    }

    #[switch_test_support::pinned_test]
    fn established_connection_uses_changed_peer_mac() {
        with_eal(|eal| {
            let mut pair = Pair::new(
                eal,
                ["nbrmaca", "nbrmacb"],
                [pair::config(Side::A), pair::config(Side::B)],
                T0,
            );
            let ([a, b], _) = pair::establish(&mut pair, Side::A);
            pair.b.tcp_mut(&b).set_ack_delay(None);
            assert_eq!(pair.a.tcp_mut(&a).send_slice(b"before").unwrap(), 6);
            let mut data_frames = 0;
            pair.drive(
                |dir, bytes| {
                    if dir == pair::Dir::AToB {
                        let tcp = pair::segment(bytes, Side::A);
                        assert_eq!(tcp.payload, b"before");
                        data_frames += 1;
                    }
                },
                |a_stack, _| {
                    if a_stack.tcp(&a).send_queue() == 0 {
                        pair::App::Done
                    } else {
                        pair::App::Idle
                    }
                },
            );
            assert_eq!(data_frames, 1);
            let received = drain_bytes(pair.b.tcp_mut(&b)).unwrap();
            assert_eq!(received.len(), 6);
            assert_eq!(&received, b"before");

            let new_mac = EthernetAddress([2, 0, 0, 0, 0, 3]);
            pair.inject(
                Side::A,
                &[arp(
                    ArpOperation::Reply,
                    Side::A.mac(),
                    (new_mac, Side::B.ip()),
                    (Side::A.mac(), Side::A.ip()),
                )],
            );
            let turn = pair.a.turn(pair.now(), pair::BUDGET).unwrap();
            assert_eq!(
                (turn.rx_received, turn.rx_processed, turn.tx_accepted),
                (1, 1, 0)
            );
            assert_eq!(pair.a.tcp_mut(&a).send_slice(b"after").unwrap(), 5);
            assert_eq!(pair.a.send().unwrap().tx_accepted, 1);
            assert_eq!(
                pair.drain_tx(Side::A, |bytes| {
                    let eth = EthernetFrame::new_checked(bytes).unwrap();
                    assert_eq!(
                        (eth.src_addr(), eth.dst_addr(), eth.ethertype()),
                        (Side::A.mac(), new_mac, EthernetProtocol::Ipv4)
                    );
                    let caps = ChecksumCapabilities::default();
                    let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
                    let repr = Ipv4Repr::parse(&ip, &caps).unwrap();
                    assert_eq!(
                        (repr.src_addr, repr.dst_addr, repr.next_header),
                        (Side::A.ip(), Side::B.ip(), IpProtocol::Tcp)
                    );
                    let tcp = TcpRepr::parse(
                        &TcpPacket::new_checked(ip.payload()).unwrap(),
                        &Side::A.ip().into(),
                        &Side::B.ip().into(),
                        &caps,
                    )
                    .unwrap();
                    assert_eq!(
                        (tcp.src_port, tcp.dst_port, tcp.payload),
                        (pair::CLIENT_PORT, pair::SERVER_PORT, b"after".as_slice())
                    );
                }),
                1
            );
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn garp_tor_mac_flip_invalidates_warm_tcp_template_without_stall() {
        with_eal(|eal| {
            let mut pair = Pair::new(
                eal,
                ["garpmaca", "garpmacb"],
                [pair::config(Side::A), pair::config(Side::B)],
                T0,
            );
            let ([a, b], _) = pair::establish(&mut pair, Side::A);
            pair.b.tcp_mut(&b).set_ack_delay(None);

            // Warm up TcpTemplate on A with an initial order to Side::B.mac().
            assert_eq!(pair.a.tcp_mut(&a).send_slice(b"order-1").unwrap(), 7);
            let mut saw_initial_mac = false;
            pair.drive(
                |dir, bytes| {
                    if dir == pair::Dir::AToB {
                        let eth = EthernetFrame::new_checked(bytes).unwrap();
                        assert_eq!(eth.dst_addr(), Side::B.mac());
                        saw_initial_mac = true;
                    }
                },
                |a_stack, _| {
                    if a_stack.tcp(&a).send_queue() == 0 {
                        pair::App::Done
                    } else {
                        pair::App::Idle
                    }
                },
            );
            assert!(saw_initial_mac);
            assert_eq!(drain_bytes(pair.b.tcp_mut(&b)).unwrap(), b"order-1");

            // ToR failover #1: broadcast Gratuitous ARP Request announcing new MAC for Side::B.ip().
            let tor_mac_1 = EthernetAddress([0x02, 0xca, 0xfe, 0x00, 0x00, 0x01]);
            let garp_request = arp(
                ArpOperation::Request,
                EthernetAddress::BROADCAST,
                (tor_mac_1, Side::B.ip()),
                (EthernetAddress::BROADCAST, Side::B.ip()),
            );
            pair.inject(Side::A, &[garp_request]);
            let turn = pair.a.turn(pair.now(), pair::BUDGET).unwrap();
            assert_eq!((turn.rx_received, turn.rx_processed, turn.tx_accepted), (1, 1, 0));

            // Next outgoing order must immediately use tor_mac_1 without dropping or stalling.
            assert_eq!(pair.a.tcp_mut(&a).send_slice(b"order-2").unwrap(), 7);
            assert_eq!(pair.a.send().unwrap().tx_accepted, 1);
            let mut order2_frame = Vec::new();
            assert_eq!(
                pair.drain_tx(Side::A, |bytes| {
                    let eth = EthernetFrame::new_checked(bytes).unwrap();
                    assert_eq!(
                        (eth.src_addr(), eth.dst_addr(), eth.ethertype()),
                        (Side::A.mac(), tor_mac_1, EthernetProtocol::Ipv4)
                    );
                    let caps = ChecksumCapabilities::default();
                    let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
                    let tcp = TcpRepr::parse(
                        &TcpPacket::new_checked(ip.payload()).unwrap(),
                        &Side::A.ip().into(),
                        &Side::B.ip().into(),
                        &caps,
                    )
                    .unwrap();
                    assert_eq!(tcp.payload, b"order-2");
                    order2_frame = bytes.to_vec();
                }),
                1
            );
            // Simulate ToR switching the frame to B (rewriting L2 dst MAC to B's NIC MAC).
            EthernetFrame::new_unchecked(&mut order2_frame).set_dst_addr(Side::B.mac());
            pair.inject(Side::B, &[order2_frame]);
            pair.round(|_, _| {});
            pair.a.turn(pair.now(), pair::BUDGET).unwrap();
            assert_eq!(drain_bytes(pair.b.tcp_mut(&b)).unwrap(), b"order-2");
            assert_eq!(pair.a.tcp(&a).send_queue(), 0);
            assert_eq!(pair.a.tcp(&a).retransmits(), 0);

            // ToR failover #2: broadcast Gratuitous ARP Reply flipping MAC again (RFC 5227 / Linux arp_is_garp).
            let tor_mac_2 = EthernetAddress([0x02, 0xca, 0xfe, 0x00, 0x00, 0x02]);
            let garp_reply = arp(
                ArpOperation::Reply,
                EthernetAddress::BROADCAST,
                (tor_mac_2, Side::B.ip()),
                (tor_mac_2, Side::B.ip()),
            );
            pair.inject(Side::A, &[garp_reply]);
            let turn = pair.a.turn(pair.now(), pair::BUDGET).unwrap();
            assert_eq!((turn.rx_received, turn.rx_processed, turn.tx_accepted), (1, 1, 0));

            assert_eq!(pair.a.tcp_mut(&a).send_slice(b"order-3").unwrap(), 7);
            assert_eq!(pair.a.send().unwrap().tx_accepted, 1);
            let mut order3_frame = Vec::new();
            assert_eq!(
                pair.drain_tx(Side::A, |bytes| {
                    let eth = EthernetFrame::new_checked(bytes).unwrap();
                    assert_eq!(eth.dst_addr(), tor_mac_2);
                    let caps = ChecksumCapabilities::default();
                    let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
                    let tcp = TcpRepr::parse(
                        &TcpPacket::new_checked(ip.payload()).unwrap(),
                        &Side::A.ip().into(),
                        &Side::B.ip().into(),
                        &caps,
                    )
                    .unwrap();
                    assert_eq!(tcp.payload, b"order-3");
                    order3_frame = bytes.to_vec();
                }),
                1
            );
            EthernetFrame::new_unchecked(&mut order3_frame).set_dst_addr(Side::B.mac());
            pair.inject(Side::B, &[order3_frame]);
            pair.round(|_, _| {});
            pair.a.turn(pair.now(), pair::BUDGET).unwrap();
            assert_eq!(drain_bytes(pair.b.tcp_mut(&b)).unwrap(), b"order-3");
            assert_eq!(pair.a.tcp(&a).send_queue(), 0);
            assert_eq!(pair.a.tcp(&a).retransmits(), 0);

            drop((a, b));
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn zero_neighbor_capacity_is_invalid_config() {
        with_eal(|eal| {
            let fixture = RingPort::new("nbrzero", 16, 16);
            let valid = pair::config(Side::A);
            let mut port_config = fixture.config();
            port_config.rx_pool.count = pool_count(
                rx_reserve(port_config.rx_descriptors, port_config.rx_burst, valid.rx_staging, port_config.rx_pool.cache_size),
                0,
            );
            let port = fixture.open_with(eal, port_config);
            let identity = format!("{port:?}");
            let config = StackConfig {
                max_udp_sockets: 0,
                neighbor_capacity: 0,
                ..valid
            };
            let port = match Stack::new(port, config, T0) {
                Err((port, error)) => {
                    assert_eq!(
                        error,
                        StackError::InvalidConfig("neighbor_capacity must be > 0")
                    );
                    assert_eq!(format!("{port:?}"), identity);
                    port
                }
                Ok(_) => panic!("accepted zero neighbor capacity"),
            };
            let stack = match Stack::new(port, valid, T0) {
                Ok(stack) => stack,
                Err((_, error)) => panic!("{error}"),
            };
            let port = stack.into_port();
            assert_eq!(fixture.in_use(), (0, 0));
            port.try_close().unwrap();
            fixture.close();
        });
    }

    fn gateway_pair(eal: &Eal, names: [&str; 2]) -> Pair {
        let a = StackConfig {
            gateway: Some(Side::B.ip()),
            ..pair::config(Side::A)
        };
        Pair::new(eal, names, [a, pair::config(Side::B)], T0)
    }

    #[switch_test_support::pinned_test]
    fn resolve_gateway_sends_one_request_then_mac_after_reply() {
        with_eal(|eal| {
            let mut pair = gateway_pair(eal, ["nbrresa", "nbrresb"]);
            assert_eq!(pair.a.resolve_gateway(), Ok(None));
            assert_eq!(pair.a.flush().unwrap().tx_accepted, 1);
            assert_eq!(
                pair.drain_tx(Side::A, |frame| assert_eq!(frame, request(Side::B.ip()))),
                1
            );
            pair.inject(Side::A, &[reply(Side::B.ip(), Side::B.mac())]);
            assert_eq!(pair.a.receive(T0, pair::BUDGET).unwrap().rx_processed, 1);
            assert_eq!(pair.a.resolve_gateway(), Ok(Some(Side::B.mac())));
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn resolve_gateway_stale_entry_returns_mac_and_owes_probe() {
        with_eal(|eal| {
            let mut pair = gateway_pair(eal, ["nbrstalea", "nbrstaleb"]);
            assert_eq!(pair.a.resolve_gateway(), Ok(None));
            assert_eq!(pair.a.flush().unwrap().tx_accepted, 1);
            assert_eq!(
                pair.drain_tx(Side::A, |frame| assert_eq!(frame, request(Side::B.ip()))),
                1
            );
            pair.inject(Side::A, &[reply(Side::B.ip(), Side::B.mac())]);
            assert_eq!(pair.a.receive(T0, pair::BUDGET).unwrap().rx_processed, 1);

            let stale = T0 + Duration::from_secs(60);
            pair.a.receive(stale, pair::BUDGET).unwrap();
            assert_eq!(pair.a.resolve_gateway(), Ok(Some(Side::B.mac())));
            assert_eq!(pair.a.send().unwrap().tx_accepted, 1);
            assert_eq!(
                pair.drain_tx(Side::A, |frame| assert_eq!(frame, request(Side::B.ip()))),
                1
            );
            assert_eq!(pair.close(), 0);
        });
    }

}

mod icmp {
    // Unicast ICMPv4 echo requests get replies. Broadcast requests, invalid requests,
    // and unknown IPv4 protocols are dropped. Closed UDP ports are dropped and counted.

    use dpdk_smoltcp::smoltcp::phy::ChecksumCapabilities;
    use dpdk_smoltcp::smoltcp::time::Instant;
    use dpdk_smoltcp::smoltcp::wire::{
        ArpOperation, EthernetAddress, EthernetFrame, EthernetProtocol, EthernetRepr,
        Icmpv4Packet, Icmpv4Repr, IpProtocol, Ipv4Address, Ipv4Cidr, Ipv4Packet,
        Ipv4Repr, UdpPacket, UdpRepr,
    };
    use dpdk_smoltcp::{Port, Stack, StackConfig, DEFAULT_NEIGHBOR_CAPACITY};

    use switch_test_kit::{ring_port, with_eal};
    use ring_port::{arp, RingPort};

    const OURS: EthernetAddress = EthernetAddress([0x02, 0, 0, 0, 0, 0x01]);
    const OUR_IP: Ipv4Address = Ipv4Address::new(10, 0, 0, 1);
    const PEER: EthernetAddress = EthernetAddress([0x02, 0, 0, 0, 0, 0x02]);
    const PEER_IP: Ipv4Address = Ipv4Address::new(10, 0, 0, 2);
    const T0: Instant = Instant::from_millis_const(5_000);

    fn stack(port: Port) -> Stack {
        let config = StackConfig {
            max_udp_sockets: 0,
            ethernet: OURS,
            ipv4: Ipv4Cidr::new(OUR_IP, 24),
            gateway: None,
            paths: &[],
            owned_ipv4: &[],
            random_seed: 1,
            neighbor_capacity: DEFAULT_NEIGHBOR_CAPACITY,
            max_sockets: 1,
            rx_staging: 8,
            tx_pending: 8,
        };
        match Stack::new(port, config, T0) {
            Ok(stack) => stack,
            Err((_, error)) => panic!("{error}"),
        }
    }

    fn learn_peer(stack: &mut Stack, fixture: &RingPort) {
        fixture.inject(&[arp(
            ArpOperation::Request,
            EthernetAddress::BROADCAST,
            (PEER, PEER_IP),
            (EthernetAddress([0; 6]), OUR_IP),
        )]);
        stack.turn(T0, 8).unwrap();
        assert_eq!(fixture.take_tx().len(), 1);
    }

    fn echo_request(src_addr: Ipv4Address, dst_addr: Ipv4Address, corrupt: bool) -> Vec<u8> {
        let caps = ChecksumCapabilities::default();
        let data = [0x5a; 57];
        let icmp = Icmpv4Repr::EchoRequest {
            ident: 0x1234,
            seq_no: 0xabcd,
            data: &data,
        };
        let eth = EthernetRepr {
            src_addr: PEER,
            dst_addr: if dst_addr == Ipv4Address::BROADCAST || dst_addr == Ipv4Address::new(10, 0, 0, 255) {
                EthernetAddress::BROADCAST
            } else {
                OURS
            },
            ethertype: EthernetProtocol::Ipv4,
        };
        let ip = Ipv4Repr {
            src_addr,
            dst_addr,
            next_header: IpProtocol::Icmp,
            payload_len: icmp.buffer_len(),
            hop_limit: 31,
        };
        let mut bytes = vec![0; eth.buffer_len() + ip.buffer_len() + ip.payload_len];
        let mut frame = EthernetFrame::new_unchecked(&mut bytes);
        eth.emit(&mut frame);
        let mut packet = Ipv4Packet::new_unchecked(frame.payload_mut());
        ip.emit(&mut packet, &caps);
        let mut icmp_packet = Icmpv4Packet::new_unchecked(packet.payload_mut());
        icmp.emit(&mut icmp_packet, &caps);
        if corrupt {
            icmp_packet.set_checksum(icmp_packet.checksum() ^ 1);
        }
        bytes
    }

    #[switch_test_support::pinned_test]
    fn unicast_echo_reply_preserves_ident_seq_and_odd_payload() {
        with_eal(|eal| {
            let fixture = RingPort::new("icmpecho", 16, 16);
            let mut stack = stack(fixture.open(eal));
            learn_peer(&mut stack, &fixture);
            fixture.inject(&[echo_request(PEER_IP, OUR_IP, false)]);
            let turn = stack.turn(T0 + dpdk_smoltcp::smoltcp::time::Duration::from_millis(1), 8).unwrap();
            assert_eq!(turn.rx_processed, 1);
            assert_eq!(turn.tx_accepted, 1);
            let sent = fixture.take_tx();
            assert_eq!(sent.len(), 1, "expected one echo reply frame");
            let eth = EthernetFrame::new_checked(&sent[0]).unwrap();
            assert_eq!(eth.src_addr(), OURS);
            assert_eq!(eth.dst_addr(), PEER);
            assert_eq!(eth.ethertype(), EthernetProtocol::Ipv4);
            let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
            assert!(ip.verify_checksum());
            let caps = ChecksumCapabilities::default();
            let ip_repr = Ipv4Repr::parse(&ip, &caps).unwrap();
            assert_eq!(ip_repr, Ipv4Repr {
                src_addr: OUR_IP,
                dst_addr: PEER_IP,
                next_header: IpProtocol::Icmp,
                payload_len: 8 + 57,
                hop_limit: 64,
            });
            let icmp = Icmpv4Packet::new_checked(ip.payload()).unwrap();
            assert!(icmp.verify_checksum());
            assert_eq!(Icmpv4Repr::parse(&icmp, &caps).unwrap(), Icmpv4Repr::EchoReply {
                ident: 0x1234,
                seq_no: 0xabcd,
                data: &[0x5a; 57],
            });
            let port = stack.into_port();
            assert_eq!(fixture.in_use(), (0, 0));
            port.try_close().unwrap();
            fixture.close();
        });
    }

    #[switch_test_support::pinned_test]
    fn closed_udp_port_dropped_counted_no_reply() {
        with_eal(|eal| {
            let fixture = RingPort::new("udpclosed", 16, 16);
            let mut stack = stack(fixture.open(eal));
            let caps = ChecksumCapabilities::default();
            let payload = b"closed port";
            let udp = UdpRepr {
                src_port: 4321,
                dst_port: 1234,
            };
            let eth = EthernetRepr {
                src_addr: PEER,
                dst_addr: OURS,
                ethertype: EthernetProtocol::Ipv4,
            };
            let ip = Ipv4Repr {
                src_addr: PEER_IP,
                dst_addr: OUR_IP,
                next_header: IpProtocol::Udp,
                payload_len: udp.header_len() + payload.len(),
                hop_limit: 64,
            };
            let mut bytes = vec![0; eth.buffer_len() + ip.buffer_len() + ip.payload_len];
            let mut frame = EthernetFrame::new_unchecked(&mut bytes);
            eth.emit(&mut frame);
            let mut packet = Ipv4Packet::new_unchecked(frame.payload_mut());
            ip.emit(&mut packet, &caps);
            udp.emit(
                &mut UdpPacket::new_unchecked(packet.payload_mut()),
                &PEER_IP.into(),
                &OUR_IP.into(),
                payload.len(),
                |buffer| buffer.copy_from_slice(payload),
                &caps,
            );
            fixture.inject(&[bytes]);
            let turn = stack.turn(T0, 8).unwrap();
            assert_eq!(turn.rx_processed, 1);
            assert_eq!(turn.tx_accepted, 0);
            assert!(fixture.take_tx().is_empty());
            let port = stack.into_port();
            assert_eq!(fixture.in_use(), (0, 0));
            port.try_close().unwrap();
            fixture.close();
        });
    }
}

mod owned_ipv4 {
    // `StackConfig::owned_ipv4`: the Stack answers ARP and ICMP echo for every owned address, from
    // that address, and for no neighbour; `Stack::new` refuses an owned set holding a non-unicast
    // address, the gateway or the subnet broadcast.

    use dpdk_smoltcp::smoltcp::phy::ChecksumCapabilities;
    use dpdk_smoltcp::smoltcp::time::{Duration, Instant};
    use dpdk_smoltcp::smoltcp::wire::{
        ArpOperation, ArpPacket, ArpRepr, EthernetAddress, EthernetFrame, EthernetProtocol,
        EthernetRepr, Icmpv4Packet, Icmpv4Repr, IpProtocol, Ipv4Address, Ipv4Cidr, Ipv4Packet,
        Ipv4Repr,
    };
    use dpdk_smoltcp::{Port, Stack, StackConfig, StackError, DEFAULT_NEIGHBOR_CAPACITY};

    use switch_test_kit::{ring_port, with_eal};
    use ring_port::{arp, RingPort};

    const OURS: EthernetAddress = EthernetAddress([0x02, 0, 0, 0, 0, 0x01]);
    const OUR_IP: Ipv4Address = Ipv4Address::new(10, 0, 0, 1);
    const PEER: EthernetAddress = EthernetAddress([0x02, 0, 0, 0, 0, 0x02]);
    const PEER_IP: Ipv4Address = Ipv4Address::new(10, 0, 0, 2);
    const GATEWAY: Ipv4Address = Ipv4Address::new(10, 0, 0, 254);
    const T0: Instant = Instant::from_millis_const(5_000);
    /// Requests per turn: the RX and TX rings hold 15.
    const BATCH: usize = 8;

    fn config(subnet: Ipv4Cidr, owned: &[Ipv4Cidr]) -> StackConfig<'_> {
        StackConfig {
            max_udp_sockets: 0,
            ethernet: OURS,
            ipv4: subnet,
            gateway: Some(GATEWAY),
            paths: &[],
            owned_ipv4: owned,
            random_seed: 1,
            neighbor_capacity: DEFAULT_NEIGHBOR_CAPACITY,
            max_sockets: 1,
            rx_staging: 16,
            tx_pending: 16,
        }
    }

    fn stack(port: Port, subnet: Ipv4Cidr, owned: &[Ipv4Cidr]) -> Stack {
        match Stack::new(port, config(subnet, owned), T0) {
            Ok(stack) => stack,
            Err((_, error)) => panic!("{error}"),
        }
    }

    fn finish(fixture: RingPort, stack: Stack) {
        assert!(fixture.take_tx().is_empty());
        let port = stack.into_port();
        assert_eq!(fixture.in_use(), (0, 0));
        port.try_close().unwrap();
        fixture.close();
    }

    fn arp_request(target: Ipv4Address) -> Vec<u8> {
        arp(
            ArpOperation::Request,
            EthernetAddress::BROADCAST,
            (PEER, PEER_IP),
            (EthernetAddress([0; 6]), target),
        )
    }

    /// The Ethernet and ARP fields of one ARP reply from us to the peer; its sender address.
    fn arp_reply_sender(bytes: &[u8]) -> Ipv4Address {
        let eth = EthernetFrame::new_checked(bytes).unwrap();
        assert_eq!(
            (eth.src_addr(), eth.dst_addr(), eth.ethertype()),
            (OURS, PEER, EthernetProtocol::Arp)
        );
        let ArpRepr::EthernetIpv4 {
            operation,
            source_hardware_addr,
            source_protocol_addr,
            target_hardware_addr,
            target_protocol_addr,
        } = ArpRepr::parse(&ArpPacket::new_checked(eth.payload()).unwrap()).unwrap()
        else {
            panic!("not an Ethernet/IPv4 ARP packet");
        };
        assert_eq!(operation, ArpOperation::Reply);
        assert_eq!((source_hardware_addr, target_hardware_addr), (OURS, PEER));
        assert_eq!(target_protocol_addr, PEER_IP);
        source_protocol_addr
    }

    /// Ask for every target in batches; return the sender addresses of the replies, in order.
    fn arp_replies(stack: &mut Stack, fixture: &RingPort, targets: &[Ipv4Address]) -> Vec<Ipv4Address> {
        let mut replied = Vec::new();
        for batch in targets.chunks(BATCH) {
            fixture.inject(&batch.iter().map(|&target| arp_request(target)).collect::<Vec<_>>());
            let turn = stack.turn(T0, BATCH).unwrap();
            assert_eq!((turn.rx_processed, turn.rx_staged), (batch.len(), 0));
            replied.extend(fixture.take_tx().iter().map(|bytes| arp_reply_sender(bytes)));
        }
        replied
    }

    #[switch_test_support::pinned_test]
    fn merged_ranges_answer_at_their_edges_only() {
        with_eal(|eal| {
            let owned: Vec<Ipv4Cidr> = ["10.0.0.32/28", "10.0.0.40/32", "10.0.0.40/32", "10.0.0.48/28", "10.0.0.100/32"]
                .iter()
                .map(|text| text.parse().unwrap())
                .collect();
            let fixture = RingPort::new("ownmerge", 16, 16);
            let mut stack = stack(fixture.open(eal), Ipv4Cidr::new(OUR_IP, 24), &owned);
            let ip = |last| Ipv4Address::new(10, 0, 0, last);
            let targets = [ip(31), ip(32), ip(40), ip(47), ip(48), ip(63), ip(64), ip(99), ip(100), ip(101)];
            assert_eq!(
                arp_replies(&mut stack, &fixture, &targets),
                [ip(32), ip(40), ip(47), ip(48), ip(63), ip(100)]
            );
            finish(fixture, stack);
        });
    }

    fn echo_request(dst_addr: Ipv4Address) -> Vec<u8> {
        let caps = ChecksumCapabilities::default();
        let icmp = Icmpv4Repr::EchoRequest { ident: 7, seq_no: 9, data: b"owned" };
        let eth = EthernetRepr { src_addr: PEER, dst_addr: OURS, ethertype: EthernetProtocol::Ipv4 };
        let ip = Ipv4Repr {
            src_addr: PEER_IP,
            dst_addr,
            next_header: IpProtocol::Icmp,
            payload_len: icmp.buffer_len(),
            hop_limit: 64,
        };
        let mut bytes = vec![0; eth.buffer_len() + ip.buffer_len() + ip.payload_len];
        let mut frame = EthernetFrame::new_unchecked(&mut bytes);
        eth.emit(&mut frame);
        let mut packet = Ipv4Packet::new_unchecked(frame.payload_mut());
        ip.emit(&mut packet, &caps);
        icmp.emit(&mut Icmpv4Packet::new_unchecked(packet.payload_mut()), &caps);
        bytes
    }

    #[switch_test_support::pinned_test]
    fn icmp_echo_reply_comes_from_the_owned_address() {
        with_eal(|eal| {
            let in_subnet = Ipv4Address::new(10, 0, 0, 77);
            let outside = Ipv4Address::new(192, 168, 5, 5);
            let owned = [Ipv4Cidr::new(in_subnet, 32), Ipv4Cidr::new(outside, 32)];
            let fixture = RingPort::new("ownicmp", 16, 16);
            let mut stack = stack(fixture.open(eal), Ipv4Cidr::new(OUR_IP, 24), &owned);
            assert_eq!(arp_replies(&mut stack, &fixture, &[OUR_IP]), [OUR_IP]);
            let caps = ChecksumCapabilities::default();
            let now = T0 + Duration::from_millis(1);
            for dst in [OUR_IP, in_subnet, outside] {
                fixture.inject(&[echo_request(dst)]);
                assert_eq!(stack.turn(now, 8).unwrap().tx_accepted, 1, "{dst}");
                let sent = fixture.take_tx();
                let eth = EthernetFrame::new_checked(&sent[0]).unwrap();
                assert_eq!((eth.src_addr(), eth.dst_addr()), (OURS, PEER));
                let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
                let repr = Ipv4Repr::parse(&ip, &caps).unwrap();
                assert_eq!((repr.src_addr, repr.dst_addr, repr.next_header), (dst, PEER_IP, IpProtocol::Icmp));
                let icmp = Icmpv4Packet::new_checked(ip.payload()).unwrap();
                assert_eq!(
                    Icmpv4Repr::parse(&icmp, &caps).unwrap(),
                    Icmpv4Repr::EchoReply { ident: 7, seq_no: 9, data: b"owned" }
                );
            }
            fixture.inject(&[echo_request(Ipv4Address::new(10, 0, 0, 78))]);
            assert_eq!(stack.turn(now, 8).unwrap().tx_accepted, 0);
            finish(fixture, stack);
        });
    }

    #[switch_test_support::pinned_test]
    fn stack_new_validates_owned_addresses() {
        with_eal(|eal| {
            let fixture = RingPort::new("ownvalid", 16, 16);
            let mut port = fixture.open(eal);
            let subnet = Ipv4Cidr::new(OUR_IP, 24);
            for (text, reason) in [
                ("0.0.0.0/32", "owned IPv4 addresses must be unicast"),
                ("224.0.0.5/32", "owned IPv4 addresses must be unicast"),
                ("255.255.255.255/32", "owned IPv4 addresses must be unicast"),
                ("10.0.0.254/32", "owned IPv4 addresses must not include the gateway"),
                ("10.0.0.240/28", "owned IPv4 addresses must not include the gateway"),
                ("10.0.0.255/32", "owned IPv4 addresses must not include the subnet's broadcast address"),
                ("10.0.1.7/24", "owned IPv4 prefix has host bits set"),
            ] {
                let owned = [text.parse::<Ipv4Cidr>().unwrap()];
                port = match Stack::new(port, config(subnet, &owned), T0) {
                    Ok(_) => panic!("{text} accepted"),
                    Err((port, error)) => {
                        assert_eq!(error, StackError::InvalidConfig(reason), "{text}");
                        port
                    }
                };
            }
            let owned = [Ipv4Cidr::new(Ipv4Address::new(10, 0, 0, 253), 32)];
            let stack = stack(port, subnet, &owned);
            finish(fixture, stack);
        });
    }

    #[switch_test_support::pinned_test]
    fn listen_refuses_unowned_address_and_accepts_on_owned() {
        use dpdk_smoltcp::smoltcp::socket::tcp::{ListenError, State};
        use dpdk_smoltcp::smoltcp::wire::{IpEndpoint, IpListenEndpoint};
        use switch_test_kit::pair::{self, tcp_socket_sized, App, Pair, Side};

        with_eal(|eal| {
            let owned_ip = Ipv4Address::new(10, 0, 0, 77);
            let owned = [Ipv4Cidr::new(owned_ip, 32)];
            let configs = [pair::config(Side::A), StackConfig { owned_ipv4: &owned, ..pair::config(Side::B) }];
            let mut pair = Pair::new(eal, ["ownla", "ownlb"], configs, pair::T0);
            let server = pair.b.add_tcp(tcp_socket_sized(4096)).unwrap();
            let snapshot = |stack: &Stack| {
                let socket = stack.tcp(&server);
                (
                    socket.state(),
                    socket.listen_endpoint(),
                    socket.local_endpoint(),
                    socket.recv_capacity(),
                    socket.send_capacity(),
                )
            };
            let before = snapshot(&pair.b);
            for foreign in [Side::A.ip(), Ipv4Address::new(10, 0, 0, 78), Ipv4Address::new(192, 0, 2, 1)] {
                assert_eq!(pair.b.listen(&server, (foreign, 80)), Err(ListenError::Unaddressable));
                assert_eq!(snapshot(&pair.b), before, "{foreign}");
            }
            pair.b.listen(&server, (owned_ip, 80)).unwrap();
            let listening = snapshot(&pair.b);
            assert_eq!((listening.0, listening.1), (State::Listen, IpListenEndpoint::from((owned_ip, 80))));
            assert_eq!(pair.b.listen(&server, (Side::A.ip(), 80)), Err(ListenError::Unaddressable));
            assert_eq!(snapshot(&pair.b), listening);
            pair.b.listen(&server, (Side::B.ip(), 81)).unwrap_err();
            assert_eq!(snapshot(&pair.b), listening);

            let client = pair.a.add_tcp(tcp_socket_sized(4096)).unwrap();
            pair.a.connect(&client, IpEndpoint::new(owned_ip.into(), 80), 49152).unwrap();
            pair.drive(|_, _| {}, |a, b| {
                if a.tcp(&client).state() == State::Established && b.tcp(&server).state() == State::Established {
                    App::Done
                } else {
                    App::Idle
                }
            });
            assert_eq!(pair.b.tcp(&server).local_endpoint(), Some(IpEndpoint::new(owned_ip.into(), 80)));
            assert_eq!(pair.a.tcp(&client).remote_endpoint(), Some(IpEndpoint::new(owned_ip.into(), 80)));
            pair.close();
        });
    }
}

mod path_policy {
    use switch_test_kit::pair::{config, drain_bytes, pattern, tcp_socket_sized, Side, BUDGET, T0};
    use switch_test_kit::ring_port::{resize, RingPort};
    use switch_test_kit::with_eal;
    use dpdk_smoltcp::smoltcp::iface::PathMtu;
    use dpdk_smoltcp::smoltcp::phy::ChecksumCapabilities;
    use dpdk_smoltcp::smoltcp::socket::tcp::State;
    use dpdk_smoltcp::smoltcp::time::Instant;
    use dpdk_smoltcp::smoltcp::wire::{
        EthernetAddress, EthernetFrame, EthernetProtocol, IpEndpoint, IpProtocol, Ipv4Address,
        Ipv4Cidr, Ipv4Packet, Ipv4Repr, TcpControl, TcpPacket, TcpRepr,
    };
    use dpdk_smoltcp::{
        frame_reserve, Eal, Stack, TcpHandle, UdpConfig, UdpSendError,
    };

    const A: usize = 0;
    const B: usize = 1;
    const C: usize = 2;
    const BUFFER: usize = 32 * 1024;
    const TRANSFER: usize = 64 * 1024;
    const ROUNDS: usize = 100_000;
    fn ip(node: usize) -> Ipv4Address {
        Ipv4Address::new(10, 0, 0, 11 + u8::try_from(node).unwrap())
    }

    fn mac(node: usize) -> EthernetAddress {
        EthernetAddress([2, 0, 0, 0, 0, 21 + u8::try_from(node).unwrap()])
    }

    const UDP_PORT: u16 = 1234;

    fn endpoint(node: usize, port: u16) -> IpEndpoint {
        IpEndpoint::new(ip(node).into(), port)
    }

    struct Frame {
        from: usize,
        to: usize,
        bytes: Vec<u8>,
        dropped: bool,
    }

    struct Network {
        stacks: [Stack; 3],
        rings: [RingPort; 3],
        now: Instant,
        capture: Vec<Frame>,
    }

    impl Network {
        fn new(eal: &Eal, names: [&str; 3]) -> Self {
            let rings = names.map(|name| RingPort::new(name, 64, 64));
            let paths = [PathMtu { prefix: Ipv4Cidr::new(ip(C), 32), mtu: 1500 }];
            let stacks = [A, B, C].map(|node| {
                let mut stack = config(Side::A);
                stack.ethernet = mac(node);
                stack.ipv4 = Ipv4Cidr::new(ip(node), 24);
                stack.random_seed = 11 + u64::try_from(node).unwrap();
                stack.max_sockets = 4;
                stack.max_udp_sockets = 2;
                stack.paths = if node == A { &paths } else { &[] };
                let mut port = rings[node].config();
                resize(&mut port, 9000, 9216);
                port.rx_pool.count = 8191;
                port.tx_pool.count = 127;
                port.frame_pool.count = switch_test_kit::pair::pool_count(
                    frame_reserve(port.tx_descriptors, stack.tx_pending),
                    switch_test_kit::pair::windows(9000, std::iter::repeat_n(BUFFER, stack.max_sockets)),
                );
                match Stack::new(rings[node].open_with(eal, port), stack, T0) {
                    Ok(stack) => stack,
                    Err((_, error)) => panic!("{error}"),
                }
            });
            Self { stacks, rings, now: T0, capture: Vec::new() }
        }

        fn step(&mut self, mut drop_frame: impl FnMut(&Frame) -> bool) {
            for from in [A, B, C] {
                self.stacks[from].turn(self.now, BUDGET).unwrap();
                for bytes in self.rings[from].take_tx() {
                    let eth = EthernetFrame::new_checked(bytes.as_slice()).unwrap();
                    assert_eq!(eth.src_addr(), mac(from));
                    let dst = eth.dst_addr();
                    if dst == EthernetAddress::BROADCAST {
                        assert_eq!(eth.ethertype(), EthernetProtocol::Arp);
                    } else {
                        assert!([A, B, C].into_iter().any(|node| mac(node) == dst));
                    }
                    for to in [A, B, C] {
                        if to == from || (dst != mac(to) && dst != EthernetAddress::BROADCAST) {
                            continue;
                        }
                        let mut frame = Frame { from, to, bytes: bytes.clone(), dropped: false };
                        frame.dropped = drop_frame(&frame);
                        if !frame.dropped {
                            self.rings[to].inject(std::slice::from_ref(&frame.bytes));
                        }
                        self.capture.push(frame);
                    }
                }
            }
            self.now = Instant::from_micros(self.now.total_micros().checked_add(1000)
                .expect("clock overflow"));
        }

        fn connect(&mut self, client: usize, server: usize, port: u16) -> [(usize, TcpHandle); 2] {
            let listener = self.stacks[server].add_tcp(tcp_socket_sized(BUFFER)).unwrap();
            self.stacks[server].listen(&listener, port).unwrap();
            let active = self.stacks[client].add_tcp(tcp_socket_sized(BUFFER)).unwrap();
            self.stacks[client].connect(&active, endpoint(server, port), port.checked_add(10_000)
                .expect("client port overflow")).unwrap();
            [(client, active), (server, listener)]
        }

        fn close(self) {
            let ports = self.stacks.map(Stack::into_port);
            for ring in &self.rings {
                ring.drain();
                assert_eq!(ring.in_use(), (0, 0));
                ring.assert_returned_exactly_once();
            }
            for port in ports {
                port.try_close().unwrap();
            }
            for ring in self.rings {
                ring.close();
            }
        }
    }

    fn segment(frame: &Frame) -> Option<TcpRepr<'_>> {
        let eth = EthernetFrame::new_checked(frame.bytes.as_slice()).unwrap();
        if eth.ethertype() != EthernetProtocol::Ipv4 {
            return None;
        }
        let packet = Ipv4Packet::new_checked(eth.payload()).unwrap();
        let caps = ChecksumCapabilities::default();
        let repr = Ipv4Repr::parse(&packet, &caps).unwrap();
        assert_eq!((repr.src_addr, repr.dst_addr), (ip(frame.from), ip(frame.to)));
        if repr.next_header != IpProtocol::Tcp {
            return None;
        }
        let tcp = TcpPacket::new_checked(packet.payload()).unwrap();
        Some(TcpRepr::parse(&tcp, &ip(frame.from).into(), &ip(frame.to).into(), &caps).unwrap())
    }

    fn establish(net: &mut Network, connections: &[[(usize, TcpHandle); 2]]) {
        for _ in 0..ROUNDS {
            net.step(|_| false);
            if connections.iter().flatten().all(|(node, handle)| {
                net.stacks[*node].tcp(handle).state() == State::Established
            }) {
                return;
            }
        }
        panic!("TCP handshakes did not complete");
    }

    fn transfer(
        net: &mut Network,
        connections: &[[(usize, TcpHandle); 2]],
        directions: usize,
        mut drop_frame: impl FnMut(&Frame) -> bool,
    ) {
        let streams = connections.len().checked_mul(directions).expect("stream count overflow");
        let data: Vec<_> = (0..streams).map(|i| pattern(TRANSFER, 1 + u32::try_from(i).unwrap()))
            .collect();
        let mut written = vec![0usize; streams];
        let mut received = vec![Vec::new(); streams];
        for _ in 0..ROUNDS {
            for (connection, ends) in connections.iter().enumerate() {
                for direction in 0..directions {
                    let i = connection.checked_mul(directions).and_then(|n| n.checked_add(direction))
                        .expect("stream index overflow");
                    let (from, sender) = &ends[direction];
                    let (to, receiver) = &ends[1 - direction];
                    let sent = net.stacks[*from].tcp_mut(sender).send_slice(&data[i][written[i]..]).unwrap();
                    written[i] = written[i].checked_add(sent).expect("sent byte count overflow");
                    received[i].extend_from_slice(&drain_bytes(net.stacks[*to].tcp_mut(receiver)).unwrap());
                    assert!(received[i].len() <= data[i].len());
                }
            }
            if received.iter().zip(&data).all(|(got, sent)| got.len() == sent.len()) {
                assert_eq!(received, data);
                return;
            }
            net.step(&mut drop_frame);
        }
        panic!("TCP transfers did not complete");
    }

    #[switch_test_support::pinned_test]
    fn one_stack_mixed_tcp_mss_active_and_passive() {
        with_eal(|eal| {
            let mut net = Network::new(eal, ["mixma", "mixmb", "mixmc"]);
            let connections = [
                net.connect(A, B, 8001), net.connect(A, C, 8002),
                net.connect(B, A, 8003), net.connect(C, A, 8004),
            ];
            establish(&mut net, &connections);
            for [(client, active), (server, passive)] in &connections {
                let client_port = net.stacks[*client].tcp(active).local_endpoint().unwrap().port;
                let server_port = net.stacks[*server].tcp(passive).local_endpoint().unwrap().port;
                for (from, to, src_port, dst_port, ack) in [
                    (*client, *server, client_port, server_port, false),
                    (*server, *client, server_port, client_port, true),
                ] {
                    let offers: Vec<_> = net.capture.iter().filter(|f| f.from == from && f.to == to)
                        .filter_map(segment).filter(|tcp| {
                            tcp.control == TcpControl::Syn && tcp.ack_number.is_some() == ack
                                && (tcp.src_port, tcp.dst_port) == (src_port, dst_port)
                        }).map(|tcp| tcp.max_seg_size).collect();
                    assert_eq!(offers, [Some(if from == A && to == C { 1460 } else { 8960 })]);
                }
            }
            transfer(&mut net, &connections, 2, |_| false);
            for frame in &net.capture {
                assert!(!frame.dropped);
                if frame.from == C || frame.to == C {
                    assert!(frame.bytes.len() <= 1514, "oversized frame involving C");
                }
                if let Some(tcp) = segment(frame) {
                    if !tcp.payload.is_empty() {
                        let cap = if frame.from == C || frame.to == C { 1460 } else { 8960 };
                        assert!(tcp.payload.len() <= cap);
                    }
                }
            }
            for ends in &connections {
                for direction in 0..2 {
                    let (from, handle) = &ends[direction];
                    let (to, _) = &ends[1 - direction];
                    let port = net.stacks[*from].tcp(handle).local_endpoint().unwrap().port;
                    let cap = if *from == C || *to == C { 1460 } else { 8960 };
                    assert!(net.capture.iter().filter(|f| f.from == *from && f.to == *to)
                        .filter_map(segment).any(|tcp| tcp.src_port == port && tcp.payload.len() == cap),
                        "no full-sized segment {from}->{to} on port {port}");
                }
            }
            net.close();
        });
    }

    #[switch_test_support::pinned_test]
    fn mixed_udp_destinations() {
        with_eal(|eal| {
            let mut net = Network::new(eal, ["mixua", "mixub", "mixuc"]);
            let udp_config = |port| UdpConfig {
                port, rx_queue: 8, tx_checksum: true, broadcast: false,
                local_addr: None,
            };
            let handles = net.stacks.each_mut().map(|stack| stack.add_udp(udp_config(UDP_PORT)).unwrap());
            for to in [B, C] {
                assert_eq!(net.stacks[A].udp_send(&handles[A], Some(endpoint(to, UDP_PORT)), &[1]),
                    Err(UdpSendError::NeighborPending));
                for _ in 0..3 {
                    net.step(|_| false);
                }
            }
            for (sequence, to) in [B, C, B, C, B, C].into_iter().enumerate() {
                if sequence == 1 {
                    let before = net.capture.len();
                    assert_eq!(net.stacks[A].udp_send(&handles[A], Some(endpoint(C, UDP_PORT)), &[7; 1473]),
                        Err(UdpSendError::TooLarge));
                    for _ in 0..2 {
                        net.step(|_| false);
                    }
                    assert_eq!(net.capture.len(), before, "oversized UDP send put frames on wire");
                    assert!(net.stacks[C].udp_mut(&handles[C]).recv().is_none());
                }
                let size = if to == B { 8972 } else { 1472 };
                let payload = pattern(size, 20 + u32::try_from(sequence).unwrap());
                let before = net.capture.len();
                assert_eq!(net.stacks[A].udp_send(&handles[A], Some(endpoint(to, UDP_PORT)), &payload), Ok(()));
                for _ in 0..2 {
                    net.step(|_| false);
                }
                assert_eq!(net.capture.len(), before + 1);
                let frame = &net.capture[before];
                assert_eq!((frame.from, frame.to, frame.dropped), (A, to, false));
                assert_eq!(frame.bytes.len(), size + 42);
                let datagram = net.stacks[to].udp_mut(&handles[to]).recv().unwrap();
                assert_eq!(datagram.src(), endpoint(A, UDP_PORT));
                assert_eq!(datagram.dst_addr(), ip(to));
                assert_eq!(datagram.payload(), payload.as_slice());
                drop(datagram);
                for node in [B, C] {
                    assert!(net.stacks[node].udp_mut(&handles[node]).recv().is_none());
                }
            }
            let connected = net.stacks[A].add_udp(udp_config(UDP_PORT + 1)).unwrap();
            net.stacks[A].udp_mut(&connected).connect(endpoint(C, UDP_PORT)).unwrap();
            let before = net.capture.len();
            assert_eq!(net.stacks[A].udp_send(&connected, None, &[8; 1473]), Err(UdpSendError::TooLarge));
            for _ in 0..2 {
                net.step(|_| false);
            }
            assert_eq!(net.capture.len(), before);
            assert!(net.stacks[C].udp_mut(&handles[C]).recv().is_none());
            net.close();
        });
    }
}

mod shared_pools {
    // Every socket of a Stack draws on one RX pool and one frame pool; nothing is reserved per
    // socket. TCP's receive capacity is an advertised window target, not an in-order data limit;
    // transmit capacity bounds queued and unacknowledged bytes. When the RX pool is empty the link
    // drops arrivals and the peer retransmits. When it falls below its low mark, the sockets
    // holding the most out-of-order frames release them, the farthest from their in-order data
    // first, until the pool is back at the mark, so out-of-order frames cannot hold the pool while
    // the segments filling their gaps are dropped.

    use std::cell::Cell;
    use std::collections::HashMap;
    use std::rc::Rc;

    use switch_test_kit::many::{self, Conn, CLIENT_BASE};
    use switch_test_kit::pair::{
        pattern, pool_count, segment, windows, App, Pair, Side, MAX_ROUNDS, T0,
    };
    use switch_test_kit::wire::{Link, Verdict};
    use switch_test_kit::with_eal;
    use dpdk_smoltcp::smoltcp::wire::TcpSeqNumber;
    use dpdk_smoltcp::{frame_reserve, rx_reserve, Eal, Stack};

    /// Each socket's receive and send buffer.
    const WINDOW: usize = 256 * 1024;
    /// RX mbufs each Stack's pool holds beyond its reserve. net_ring posts no RX mbufs, so the
    /// sockets can also take the reserve's posted-buffer and low-mark room: each pool holds 140
    /// mbufs in all, fewer than one window of frames.
    const RX_SHARE: usize = 24;
    /// `sockets` TCP and `udp` UDP slots per side; RX pools of the reserve plus `RX_SHARE`,
    /// frame pools large enough for every send queue, so only RX is shared short.
    fn shared_pair(eal: &Eal, names: [&str; 2], sockets: usize, udp: usize) -> Pair {
        let configs = [Side::A, Side::B].map(|side| dpdk_smoltcp::StackConfig {
            max_udp_sockets: udp,
            ..many::config(side, sockets)
        });
        Pair::with_ports(eal, names, configs, T0, 16, |side, port| {
            let stack = configs[side.index()];
            let reserve = rx_reserve(port.rx_descriptors, port.rx_burst, stack.rx_staging, port.rx_pool.cache_size);
            port.rx_pool.count = pool_count(reserve, RX_SHARE);
            let queues = windows(port.mtu, std::iter::repeat_n(WINDOW, sockets));
            port.frame_pool.count = pool_count(frame_reserve(port.tx_descriptors, stack.tx_pending), queues);
        })
    }

    /// Queue as much of `data[*sent..]` as the client socket takes.
    fn send_more(a: &mut Stack, conn: &Conn, data: &[u8], sent: &mut usize) -> bool {
        let written = a.tcp_mut(&conn.client).send_slice(&data[*sent..]).unwrap();
        *sent += written;
        written != 0
    }

    /// Append every in-order byte the server socket holds to `received`.
    fn read_all(b: &mut Stack, conn: &Conn, received: &mut Vec<u8>) -> bool {
        let before = received.len();
        while let Some(frame) = b.tcp_mut(&conn.server).recv().unwrap() {
            received.extend_from_slice(frame.payload());
        }
        received.len() != before
    }

    #[switch_test_support::pinned_test]
    fn rx_pool_exhaustion_drops_until_the_app_reads() {
        with_eal(|eal| {
            let mut pair = shared_pair(eal, ["shxa", "shxb"], 1, 0);
            let conns = many::open(&mut pair, 0..1, WINDOW);
            let conn = &conns[0];
            pair.a.tcp_mut(&conn.client).set_ack_delay(None);
            pair.b.tcp_mut(&conn.server).set_ack_delay(None);
            let data = pattern(WINDOW, 3);
            let mut sent = 0;
            let mut rounds = 0;
            while pair.a_to_b.pool_empty == 0 {
                rounds += 1;
                assert!(rounds < MAX_ROUNDS, "B's RX pool never ran out");
                send_more(&mut pair.a, conn, &data, &mut sent);
                pair.round(|_, _| {});
            }
            let held = pair.b.tcp(&conn.server).recv_queue();
            assert!(held < WINDOW, "B took its whole window into {RX_SHARE} shared mbufs");

            let mut received = Vec::new();
            pair.drive(|_, _| {}, |a, b| {
                let moved = send_more(a, conn, &data, &mut sent) | read_all(b, conn, &mut received);
                if received.len() == WINDOW {
                    App::Done
                } else if moved {
                    App::Moved
                } else {
                    App::Idle
                }
            });
            assert_eq!(received, data);
            assert!(pair.a.tcp(&conn.client).retransmits() > 0);
            pair.close();
        });
    }

    /// While `blocked` holds, drops every A→B TCP segment of a client port in `ports` that starts
    /// at the first data sequence number seen on that port: the connection's first segment and
    /// every resend of it, so B holds the rest out of order behind the gap.
    fn block_gaps(link: &mut Link, ports: Vec<u16>, blocked: Rc<Cell<bool>>) {
        let mut gaps: HashMap<u16, TcpSeqNumber> = HashMap::new();
        link.impair(move |frame| {
            // IPv4 carrying TCP (protocol 6); ARP and UDP pass.
            if frame[12..14] != [0x08, 0x00] || frame[23] != 6 {
                return Verdict::Deliver;
            }
            let tcp = segment(frame, Side::A);
            if tcp.payload.is_empty() || !ports.contains(&tcp.src_port) {
                return Verdict::Deliver;
            }
            let gap = *gaps.entry(tcp.src_port).or_insert(tcp.seq_number);
            if blocked.get() && tcp.seq_number == gap {
                Verdict::Drop
            } else {
                Verdict::Deliver
            }
        });
    }

    fn client_port(conn: &Conn) -> u16 {
        CLIENT_BASE + conn.id
    }

    #[switch_test_support::pinned_test]
    fn out_of_order_frames_filling_the_pool_are_pruned_and_gaps_recover() {
        with_eal(|eal| {
            const SOCKETS: u16 = 4;
            let mut pair = shared_pair(eal, ["shoa", "shob"], usize::from(SOCKETS), 0);
            let conns = many::open(&mut pair, 0..SOCKETS, WINDOW);
            let blocked = Rc::new(Cell::new(true));
            block_gaps(&mut pair.a_to_b, conns.iter().map(client_port).collect(), blocked.clone());
            let data: Vec<_> = conns.iter().map(|conn| pattern(WINDOW, 10 + u32::from(conn.id))).collect();
            let mut sent = vec![0; conns.len()];
            // 64 rounds of at most 15 frames each way: far more than B's 140-mbuf pool.
            for _ in 0..64 {
                for (index, conn) in conns.iter().enumerate() {
                    send_more(&mut pair.a, conn, &data[index], &mut sent[index]);
                }
                pair.round(|_, _| {});
            }
            for conn in &conns {
                assert_eq!(pair.b.tcp(&conn.server).recv_queue(), 0, "the gaps are still open");
            }

            blocked.set(false);
            let mut received = vec![Vec::new(); conns.len()];
            pair.drive(|_, _| {}, |a, b| {
                let mut moved = false;
                for (index, conn) in conns.iter().enumerate() {
                    moved |= send_more(a, conn, &data[index], &mut sent[index]);
                    moved |= read_all(b, conn, &mut received[index]);
                }
                if received.iter().all(|bytes| bytes.len() == WINDOW) {
                    App::Done
                } else if moved {
                    App::Moved
                } else {
                    App::Idle
                }
            });
            assert_eq!(received, data);
            pair.close();
        });
    }

}

mod port_reset {
    // A device reset in the middle of a TCP exchange: the Stack recovers the Port at its next turn
    // and the connection carries on, including the bytes the reset destroyed.

    use dpdk_smoltcp::{port_by_name, port_resets};
    use switch_dpdk_sys::rte_eth_dev_stop;
    use switch_test_kit::pair::{drain_bytes, establish, new_pair, pattern, App, Side};
    use switch_test_kit::with_eal;

    /// Less than the 4 KiB socket buffers: each side queues all of it at once.
    const DATA: usize = 3000;

    #[switch_test_support::pinned_test]
    fn reset_mid_transfer_recovers_and_keeps_the_connection() {
        with_eal(|eal| {
            let mut pair = new_pair(eal, ["rsta", "rstb"]);
            let port_b = port_by_name(eal, "net_ring_rstb").expect("B's ethdev");
            let (handles, _) = establish(&mut pair, Side::A);
            let (a_data, b_data) = (pattern(DATA, 1), pattern(DATA, 2));
            assert_eq!(pair.a.tcp_mut(&handles[0]).send_slice(&a_data), Ok(DATA));
            assert_eq!(pair.b.tcp_mut(&handles[1]).send_slice(&b_data), Ok(DATA));
            let now = pair.now();
            // A's segments wait on A's TX ring and reach B's RX ring in the first round below.
            assert!(pair.a.turn(now, 32).unwrap().tx_accepted > 0);
            assert!(pair.b.turn(now, 32).unwrap().tx_accepted > 0);

            let resets = port_resets();
            assert!(pair.drain_tx(Side::B, |_| {}) > 0, "B's in-flight data is lost");
            assert_eq!(unsafe { rte_eth_dev_stop(port_b) }, 0);
            pair.b.raise_reset();

            let (mut at_a, mut at_b) = (Vec::new(), Vec::new());
            pair.drive(
                |_, _| {},
                |a, b| {
                    at_a.extend(drain_bytes(a.tcp_mut(&handles[0])).unwrap());
                    at_b.extend(drain_bytes(b.tcp_mut(&handles[1])).unwrap());
                    if at_a.len() == DATA && at_b.len() == DATA {
                        App::Done
                    } else {
                        App::Idle
                    }
                },
            );
            assert_eq!(port_resets(), resets + 1);
            assert_eq!(at_b, a_data);
            assert_eq!(at_a, b_data);
            pair.close();
        });
    }
}
