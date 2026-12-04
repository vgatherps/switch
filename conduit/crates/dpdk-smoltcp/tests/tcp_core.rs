mod two_stack {
    use switch_test_kit::pair::drain_bytes;

    use dpdk_smoltcp::TcpHandle;
    use dpdk_smoltcp::smoltcp::socket::tcp::{self, RecvError, State};
    use dpdk_smoltcp::smoltcp::time::Duration;
    use dpdk_smoltcp::smoltcp::wire::{
        ArpOperation, EthernetAddress, TcpControl,
    };

    use switch_test_kit::{pair, ring_port, with_eal};
    use pair::{
        establish, establish_sized, new_pair, pattern, segment, App, Dir, Pair, Side, CLIENT_PORT, MAX_ROUNDS,
        SERVER_PORT,
    };
    use ring_port::arp;

    const ECHO_LEN: usize = 64 * 1024;
    fn exhaust_rx_pool(name: &std::ffi::CStr, count: u32) {
        use switch_test_kit::wire::{in_use, pool_by_name};
        use switch_dpdk_sys::{dpdk_raw_pktmbuf_alloc, dpdk_raw_pktmbuf_free};

        assert_eq!(in_use(name), 0);
        let pool = pool_by_name(name);
        for _ in 0..2 {
            let mut packets = Vec::new();
            for _ in 0..count {
                let packet = unsafe { dpdk_raw_pktmbuf_alloc(pool) };
                assert!(!packet.is_null());
                assert!(
                    !packets.contains(&packet),
                    "RX pool returned one mbuf twice"
                );
                packets.push(packet);
            }
            assert!(unsafe { dpdk_raw_pktmbuf_alloc(pool) }.is_null());
            assert_eq!(in_use(name), count);
            for packet in packets {
                unsafe { dpdk_raw_pktmbuf_free(packet) };
            }
            assert_eq!(in_use(name), 0);
        }
    }

    #[switch_test_support::pinned_test]
    fn single_hole_fill_with_all_ooo_slots_progresses() {
        with_eal(|eal| {
            const SEGMENT: usize = 1448;
            const CAPACITY: usize = 6 * SEGMENT;
            const SEGMENTS: usize = CAPACITY / SEGMENT;
            let configs = [pair::config(Side::A), pair::config(Side::B)];
            let count = pair::pool_count(
                dpdk_smoltcp::rx_reserve(16, 8, configs[0].rx_staging, 8),
                pair::windows(1500, [CAPACITY]),
            );
            let mut pair = Pair::with_ports(
                eal,
                ["holefilla", "holefillb"],
                configs,
                pair::T0,
                16,
                |_, port| {
                    port.rx_pool.count = count;
                },
            );
            let (handles, _) = establish_sized(&mut pair, Side::A, CAPACITY);
            pair.b.tcp_mut(&handles[1]).set_ack_delay(None);
            let warmup = pattern(CAPACITY, 91);
            assert_eq!(pair.a.tcp_mut(&handles[0]).send_slice(&warmup), Ok(CAPACITY));
            let mut warmed = Vec::new();
            pair.drive(
                |_, _| {},
                |a, b| {
                    let bytes = drain_bytes(b.tcp_mut(&handles[1])).unwrap();
                    let read = bytes.len();
                    warmed.extend_from_slice(&bytes[..read]);
                    if warmed.len() == CAPACITY && a.tcp(&handles[0]).send_queue() == 0 {
                        App::Done
                    } else if read > 0 {
                        App::Moved
                    } else {
                        App::Idle
                    }
                },
            );
            assert_eq!(warmed, warmup);
            // The whole warmup leaves in one flight, so B's last ACKs can still be
            // on A's ring when the send queue empties: let them land.
            while pair.round(|_, _| {}).moved() {}
            assert_eq!(pair.in_use().map(|(rx, _)| rx), [0, 0]);
            let mut dropped = false;
            pair.a_to_b.impair(move |frame| {
                if !dropped && !segment(frame, Side::A).payload.is_empty() {
                    dropped = true;
                    switch_test_kit::wire::Verdict::Drop
                } else {
                    switch_test_kit::wire::Verdict::Deliver
                }
            });
            pair.b_to_a.paused = true;
            let data = pattern(CAPACITY, 92);
            assert_eq!(data.len() / SEGMENT, SEGMENTS);
            for (index, bytes) in data.chunks(SEGMENT).enumerate() {
                assert_eq!(pair.a.tcp_mut(&handles[0]).send_slice(bytes), Ok(SEGMENT));
                let round = pair.round(|_, _| {});
                assert_eq!(round.a_to_b, 1);
                assert_eq!(pair.b.tcp(&handles[1]).recv_queue(), 0);
                assert_eq!(pair.in_use()[1].0, index as u32);
                assert_eq!(pair.b.tcp(&handles[1]).rx_refused_segments(), 0);
            }
            assert_eq!(
                pair.in_use()[1].0 as usize,
                SEGMENTS - 1
            );
            assert_eq!(pair.a_to_b.dropped, 1);
            pair.b_to_a.paused = false;
            pair.drive(
                |_, _| {},
                |a, b| {
                    assert_eq!(b.tcp(&handles[1]).rx_refused_segments(), 0);
                    if b.tcp(&handles[1]).recv_queue() == data.len()
                        && a.tcp(&handles[0]).send_queue() == 0
                    {
                        App::Done
                    } else {
                        App::Idle
                    }
                },
            );
            assert_eq!(pair.in_use()[1].0 as usize, SEGMENTS);
            let received = drain_bytes(pair.b.tcp_mut(&handles[1])).unwrap();
            assert_eq!(received.len(), data.len());
            assert_eq!(received, data);
            pair.round(|_, _| {});
            pair.round(|_, _| {});
            assert_eq!(pair.in_use().map(|(rx, _)| rx), [0, 0]);
            assert_no_drops(&pair);
            exhaust_rx_pool(c"holefilla_rxp", count);
            exhaust_rx_pool(c"holefillb_rxp", count);
            assert_eq!(pair.close(), 0);
        });
    }

    /// Exactly: client's ARP request, server's ARP reply, SYN, SYN-ACK, ACK.
    fn assert_arp_and_handshake(frames: &[(Dir, Vec<u8>)], client: Side) {
        let server = client.other();
        let dirs: Vec<Dir> = frames.iter().map(|(dir, _)| *dir).collect();
        assert_eq!(
            dirs,
            [client.dir(), server.dir(), client.dir(), server.dir(), client.dir()]
        );
        assert_eq!(
            frames[0].1,
            arp(
                ArpOperation::Request,
                EthernetAddress::BROADCAST,
                (client.mac(), client.ip()),
                (EthernetAddress::BROADCAST, server.ip()),
            )
        );
        assert_eq!(
            frames[1].1,
            arp(
                ArpOperation::Reply,
                client.mac(),
                (server.mac(), server.ip()),
                (client.mac(), client.ip()),
            )
        );

        let syn = segment(&frames[2].1, client);
        assert_eq!(
            (syn.src_port, syn.dst_port, syn.control, syn.ack_number, syn.payload.len()),
            (CLIENT_PORT, SERVER_PORT, TcpControl::Syn, None, 0)
        );
        let syn_ack = segment(&frames[3].1, server);
        assert_eq!(
            (syn_ack.src_port, syn_ack.dst_port, syn_ack.control, syn_ack.payload.len()),
            (SERVER_PORT, CLIENT_PORT, TcpControl::Syn, 0)
        );
        assert_eq!(syn_ack.ack_number, Some(syn.seq_number + 1));
        let ack = segment(&frames[4].1, client);
        assert_eq!(
            (ack.src_port, ack.dst_port, ack.control, ack.payload.len()),
            (CLIENT_PORT, SERVER_PORT, TcpControl::None, 0)
        );
        assert_eq!(ack.seq_number, syn.seq_number + 1);
        assert_eq!(ack.ack_number, Some(syn_ack.seq_number + 1));
    }

    fn assert_no_drops(pair: &Pair) {
        for link in [&pair.a_to_b, &pair.b_to_a] {
            assert_eq!((link.pool_empty, link.ring_full), (0, 0));
        }
    }

    #[switch_test_support::pinned_test]
    fn arp_and_handshake_a_connects_b_listens() {
        with_eal(|eal| {
            let mut pair = new_pair(eal, ["hs1a", "hs1b"]);
            let (_, frames) = establish(&mut pair, Side::A);
            assert_arp_and_handshake(&frames, Side::A);
            assert_no_drops(&pair);
            assert_eq!(pair.close(), 0);
        });
    }

    const WRITE_CHUNK: usize = 1000;
    const READ_CHUNK: usize = 700;
    const ECHO_BUFFER: usize = 1500;

    /// Receive calls that moved fewer bytes than requested; empty requests are
    /// not counted.
    #[derive(Debug, Default)]
    struct ShortReads {
        zero_recvs: usize,
        partial_recvs: usize,
        pending: Option<(tcp::TcpFrame, usize)>,
    }

    impl ShortReads {
        fn recv(&mut self, socket: &mut tcp::Socket<'static>, buffer: &mut [u8]) -> usize {
            let mut read = 0usize;
            while read < buffer.len() {
                if self.pending.is_none() {
                    if !socket.can_recv() { break; }
                    let Some(frame) = socket.recv().unwrap() else { break; };
                    self.pending = Some((frame, 0));
                }
                let (frame, offset) = self.pending.as_mut().unwrap();
                let n = (buffer.len() - read).min(frame.payload().len() - *offset);
                buffer[read..read + n].copy_from_slice(&frame.payload()[*offset..*offset + n]);
                *offset = offset.checked_add(n).expect("frame offset exceeds usize");
                read = read.checked_add(n).expect("read count exceeds usize");
                if *offset == frame.payload().len() {
                    self.pending = None;
                }
            }
            if read == 0 && !buffer.is_empty() {
                self.zero_recvs += 1;
            } else if read < buffer.len() {
                self.partial_recvs += 1;
            }
            read
        }

        fn assert_seen(&self) {
            let seen = [self.zero_recvs, self.partial_recvs];
            assert!(seen.iter().all(|&count| count > 0), "{self:?}");
        }
    }

    /// Writes `data` in short calls and reads the echo back.
    struct Writer<'d> {
        data: &'d [u8],
        written: usize,
        echoed: Vec<u8>,
        short: ShortReads,
    }

    impl Writer<'_> {
        fn step(&mut self, socket: &mut tcp::Socket<'static>) -> bool {
            let end = self.data.len().min(self.written + WRITE_CHUNK);
            let sent = socket.send_slice(&self.data[self.written..end]).unwrap();
            self.written += sent;
            let mut buffer = [0; READ_CHUNK];
            let read = self.short.recv(socket, &mut buffer);
            self.echoed.extend_from_slice(&buffer[..read]);
            sent + read > 0
        }
    }

    /// Returns every byte it reads through a fixed buffer.
    struct Echo {
        buffer: [u8; ECHO_BUFFER],
        held: usize,
        read: usize,
        written: usize,
        short: ShortReads,
    }

    impl Echo {
        fn new() -> Self {
            Self {
                buffer: [0; ECHO_BUFFER],
                held: 0,
                read: 0,
                written: 0,
                short: ShortReads::default(),
            }
        }

        fn step(&mut self, socket: &mut tcp::Socket<'static>) -> bool {
            let read = self.short.recv(socket, &mut self.buffer[self.held..]);
            self.held += read;
            self.read += read;
            let sent = socket.send_slice(&self.buffer[..self.held]).unwrap();
            self.buffer.copy_within(sent..self.held, 0);
            self.held -= sent;
            self.written += sent;
            read + sent > 0
        }
    }

    /// `writer` sends `data` over the connection and the other side echoes it.
    fn echo_phase(pair: &mut Pair, handles: &[TcpHandle; 2], writer: Side, data: &[u8]) {
        let echoer = writer.other();
        let mut source = Writer {
            data,
            written: 0,
            echoed: Vec::with_capacity(data.len()),
            short: ShortReads::default(),
        };
        let mut echo = Echo::new();
        pair.drive(
            |_, _| {},
            |a, b| {
                let (writer_stack, echo_stack) = writer.pick(a, b);
                let wrote = source.step(writer_stack.tcp_mut(&handles[writer.index()]));
                let echoed = echo.step(echo_stack.tcp_mut(&handles[echoer.index()]));
                if source.echoed.len() >= data.len() {
                    App::Done
                } else if wrote || echoed {
                    App::Moved
                } else {
                    App::Idle
                }
            },
        );
        assert_eq!(
            (source.written, echo.read, echo.written, source.echoed.len()),
            (data.len(), data.len(), data.len(), data.len())
        );
        assert!(source.echoed == data, "echoed bytes differ");
        source.short.assert_seen();
        echo.short.assert_seen();
    }

    /// A closes first; each side reads to `Finished`, B closes once it has.
    fn close_both(pair: &mut Pair, handles: &[TcpHandle; 2]) {
        let mut a_closed = false;
        let mut finished = [false; 2];
        pair.drive(
            |_, _| {},
            |a, b| {
                let mut moved = false;
                if !a_closed {
                    a.close(&handles[0]);
                    a_closed = true;
                    moved = true;
                }
                for (side, stack) in [(Side::A, &mut *a), (Side::B, &mut *b)] {
                    if finished[side.index()] {
                        continue;
                    }
                    let socket = stack.tcp_mut(&handles[side.index()]);
                    match socket.recv() {
                        Ok(frame) => assert!(frame.is_none()),
                        Err(RecvError::Finished) => {
                            finished[side.index()] = true;
                            if side == Side::B {
                                stack.close(&handles[side.index()]);
                            }
                            moved = true;
                        }
                        Err(error) => panic!("{error}"),
                    }
                }
                let states = (
                    a.tcp(&handles[0]).state(),
                    b.tcp(&handles[1]).state(),
                );
                if finished == [true; 2] && states == (State::TimeWait, State::Closed) {
                    App::Done
                } else if moved {
                    App::Moved
                } else {
                    App::Idle
                }
            },
        );
    }

    #[switch_test_support::pinned_test]
    fn echo_64k_each_way_short_reads_fin_close_all_pools_zero() {
        with_eal(|eal| {
            let mut pair = new_pair(eal, ["echoa", "echob"]);
            let (handles, _) = establish(&mut pair, Side::A);
            echo_phase(&mut pair, &handles, Side::A, &pattern(ECHO_LEN, 1));
            echo_phase(&mut pair, &handles, Side::B, &pattern(ECHO_LEN, 2));
            close_both(&mut pair, &handles);
            assert_no_drops(&pair);
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn two_stacks_pipelined_messages_complete_without_ack_delay() {
        with_eal(|eal| {
            const MESSAGE_LEN: usize = 300;
            const MESSAGES: usize = 12;
            let mut pair = new_pair(eal, ["wrapa", "wrapb"]);
            let (handles, _) = establish_sized(&mut pair, Side::A, 1000);
            assert_eq!(
                pair.a.tcp(&handles[0]).ack_delay(),
                Some(Duration::from_millis(10))
            );
            assert_eq!(
                pair.b.tcp(&handles[1]).ack_delay(),
                Some(Duration::from_millis(10))
            );
            let messages: Vec<_> = (0..MESSAGES)
                .map(|i| pattern(MESSAGE_LEN, i as u32))
                .collect();
            let mut written_at = vec![pair.now()];
            assert_eq!(
                pair.a.tcp_mut(&handles[0]).send_slice(&messages[0]),
                Ok(MESSAGE_LEN)
            );
            let (mut received, mut replies) = (0, 0);
            let (mut request, mut reply) = ([0; MESSAGE_LEN], [0; MESSAGE_LEN]);
            let (mut request_len, mut reply_len) = (0, 0);
            let mut request_reader = ShortReads::default();
            let mut reply_reader = ShortReads::default();
            let mut at = pair.now();

            for round in 0..MAX_ROUNDS {
                let last = pair.round_at(at, |_, _| {});
                let now = pair.now();
                let server = pair.b.tcp_mut(&handles[1]);
                let read = request_reader.recv(server, &mut request[request_len..]);
                request_len += read;
                if request_len == MESSAGE_LEN {
                    assert_eq!(request.as_slice(), messages[received]);
                    assert_eq!(server.send_slice(&request), Ok(MESSAGE_LEN));
                    received += 1;
                    request_len = 0;
                }
                let client = pair.a.tcp_mut(&handles[0]);
                let echoed = reply_reader.recv(client, &mut reply[reply_len..]);
                reply_len += echoed;
                if reply_len == MESSAGE_LEN {
                    assert_eq!(reply.as_slice(), messages[replies]);
                    let elapsed = now - written_at[replies];
                    assert!(
                        elapsed < Duration::from_millis(10),
                        "message {} reply took {elapsed}",
                        replies + 1
                    );
                    replies += 1;
                    reply_len = 0;
                }
                if replies == MESSAGES {
                    break;
                }
                let mut wrote = false;
                while written_at.len() < MESSAGES && written_at.len() - replies < 2 {
                    assert_eq!(
                        client.send_slice(&messages[written_at.len()]),
                        Ok(MESSAGE_LEN)
                    );
                    written_at.push(now);
                    wrote = true;
                }
                if !last.moved() && read + echoed == 0 && !wrote {
                    let next = [pair.a.poll_at(), pair.b.poll_at()]
                        .into_iter()
                        .flatten()
                        .min()
                        .unwrap();
                    at = next.max(now);
                }
                assert!(round + 1 < MAX_ROUNDS, "messages did not complete");
            }
            assert_eq!(
                (written_at.len(), received, replies),
                (MESSAGES, MESSAGES, MESSAGES)
            );
            assert_no_drops(&pair);
            assert_eq!(pair.close(), 0);
        });
    }
}

mod impairment {
    // Two stacks over impaired copying links: timers on the supplied clock, loss,
    // reordering, RST, FIN drain, TIME-WAIT, minimal pools and a paused wire.

    use switch_test_kit::pair::drain_bytes;
    use dpdk_smoltcp::TcpHandle;
    use dpdk_smoltcp::smoltcp::socket::tcp::{self, RecvError, SendError, State};
    use dpdk_smoltcp::smoltcp::time::Duration;
    use dpdk_smoltcp::smoltcp::wire::{TcpControl, TcpSeqNumber};
    use dpdk_smoltcp::{frame_reserve, rx_reserve, tx_reserve};
    use dpdk_smoltcp::{Stack, StackConfig, Turn};

    
    use switch_test_kit::{pair, wire, with_eal};
    use pair::{
        ceil_ms, config, establish_sized, establish_with, new_pair, pattern,
        segment, tcp_socket_sized, App, Dir, Pair, Round, Side, T0,
    };
    use wire::{Link, Verdict};

    /// Upstream `ACK_DELAY_DEFAULT`.
    const ACK_DELAY: Duration = Duration::from_millis(10);
    /// The measured RTO: RTT samples on a Pair at one instant are 0 µs, so the RTO is
    /// smoltcp's 50 ms floor.
    const RTO: Duration = Duration::from_millis(50);
    fn exhaust_rx_pool(name: &std::ffi::CStr, count: u32) {
        use switch_test_kit::wire::{in_use, pool_by_name};
        use switch_dpdk_sys::{dpdk_raw_pktmbuf_alloc, dpdk_raw_pktmbuf_free};

        assert_eq!(in_use(name), 0);
        let pool = pool_by_name(name);
        for _ in 0..2 {
            let mut packets = Vec::new();
            for _ in 0..count {
                let packet = unsafe { dpdk_raw_pktmbuf_alloc(pool) };
                assert!(!packet.is_null());
                assert!(
                    !packets.contains(&packet),
                    "RX pool returned one mbuf twice"
                );
                packets.push(packet);
            }
            assert!(unsafe { dpdk_raw_pktmbuf_alloc(pool) }.is_null());
            assert_eq!(in_use(name), count);
            for packet in packets {
                unsafe { dpdk_raw_pktmbuf_free(packet) };
            }
            assert_eq!(in_use(name), 0);
        }
    }

    #[switch_test_support::pinned_test]
    fn pair_loss_reorder_mixed_sizes() {
        with_eal(|eal| {
            const CAPACITY: usize = 4096;
            let configs = [config(Side::A), config(Side::B)];
            let pool_count = pair::pool_count(rx_reserve(16, 8, configs[0].rx_staging, 8), pair::windows(1500, [CAPACITY]));
            let mut pair =
                Pair::with_ports(eal, ["mixlossa", "mixlossb"], configs, T0, 16, |_, port| {
                    port.rx_pool.count = pool_count;
                });
            let (handles, _) = establish_sized(&mut pair, Side::A, CAPACITY);
            pair.b.tcp_mut(&handles[1]).set_ack_delay(None);
            let mut frames = 0;
            pair.a_to_b.impair(move |frame| {
                if segment(frame, Side::A).payload.is_empty() {
                    return Verdict::Deliver;
                }
                frames += 1;
                match frames {
                    1 => Verdict::Drop,
                    2 => Verdict::Hold,
                    _ => Verdict::Deliver,
                }
            });
            let lengths: Vec<_> = (1..=724).flat_map(|len| [len, 1449 - len]).collect();
            let data = pattern(lengths.iter().sum(), 93);
            let mut written = 0usize;
            let mut received = Vec::new();
            let mut pending = None;
            let mut delivered = Vec::new();
            for batch in lengths.chunks(4) {
                for &len in batch {
                    let end = written.checked_add(len).expect("written bytes fit usize");
                    assert_eq!(
                        pair.a.tcp_mut(&handles[0]).send_slice(&data[written..end]),
                        Ok(len)
                    );
                    written = end;
                    pair.round(|dir, frame| {
                        if dir == Dir::AToB {
                            let tcp = segment(frame, Side::A);
                            if !tcp.payload.is_empty() {
                                delivered.push(tcp.seq_number);
                            }
                        }
                    });
                }
                pair.drive(
                    |dir, frame| {
                        if dir == Dir::AToB {
                            let tcp = segment(frame, Side::A);
                            if !tcp.payload.is_empty() {
                                delivered.push(tcp.seq_number);
                            }
                        }
                    },
                    |a, b| {
                        let mut bytes = [0; 257];
                        let mut read = 0usize;
                        while read < bytes.len() {
                            if pending.is_none() {
                                if !b.tcp_mut(&handles[1]).can_recv() { break; }
                                let Some(frame) = b.tcp_mut(&handles[1]).recv().unwrap() else { break; };
                                pending = Some((frame, 0));
                            }
                            let (frame, offset) = pending.as_mut().unwrap();
                            let n = (bytes.len() - read).min(frame.payload().len() - *offset);
                            bytes[read..read + n].copy_from_slice(&frame.payload()[*offset..*offset + n]);
                            *offset = offset.checked_add(n).expect("frame offset exceeds usize");
                            read = read.checked_add(n).expect("read count exceeds usize");
                            if *offset == frame.payload().len() {
                                pending = None;
                            }
                        }
                        received.extend_from_slice(&bytes[..read]);
                        if received.len() == written && a.tcp(&handles[0]).send_queue() == 0 {
                            App::Done
                        } else if read > 0 {
                            App::Moved
                        } else {
                            App::Idle
                        }
                    },
                );
            }
            assert_eq!(written, data.len());
            assert_eq!(received, data);
            assert!(delivered.windows(2).any(|seq| seq[1] < seq[0]));
            assert_eq!(counts(&pair.a_to_b), (0, 0, 1, 1));
            assert_eq!(counts(&pair.b_to_a), (0, 0, 0, 0));
            pair.round(|_, _| {});
            pair.round(|_, _| {});
            assert_eq!(pair.in_use().map(|(rx, _)| rx), [0, 0]);
            exhaust_rx_pool(c"mixlossa_rxp", pool_count);
            exhaust_rx_pool(c"mixlossb_rxp", pool_count);
            assert_eq!(pair.close(), 0);
        });
    }

    /// (pool_empty, ring_full, dropped, held).
    fn counts(link: &Link) -> (u64, u64, u64, u64) {
        (link.pool_empty, link.ring_full, link.dropped, link.held)
    }

    /// One delivered TCP segment, as the tests compare them.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct Seg {
        dir: Dir,
        seq: TcpSeqNumber,
        ack: Option<TcpSeqNumber>,
        control: TcpControl,
        len: usize,
    }

    fn seg(dir: Dir, seq: TcpSeqNumber, ack: TcpSeqNumber, control: TcpControl, len: usize) -> Seg {
        Seg {
            dir,
            seq,
            ack: Some(ack),
            control,
            len,
        }
    }

    fn segs(frames: &[(Dir, Vec<u8>)]) -> Vec<Seg> {
        frames
            .iter()
            .map(|(dir, frame)| {
                let src = match dir {
                    Dir::AToB => Side::A,
                    Dir::BToA => Side::B,
                };
                let tcp = segment(frame, src);
                Seg {
                    dir: *dir,
                    seq: tcp.seq_number,
                    ack: tcp.ack_number,
                    control: tcp.control,
                    len: tcp.payload.len(),
                }
            })
            .collect()
    }

    /// A connects to B with 4 KiB buffers; returns the handles and the next
    /// sequence numbers of A and B, read off A's final handshake ACK.
    fn connect(pair: &mut Pair) -> ([TcpHandle; 2], TcpSeqNumber, TcpSeqNumber) {
        connect_with(pair, tcp_socket_sized(4096))
    }

    /// `connect` with `socket` on both sides.
    fn connect_with(pair: &mut Pair, socket: tcp::Config) -> ([TcpHandle; 2], TcpSeqNumber, TcpSeqNumber) {
        let (handles, frames) = establish_with(pair, Side::A, socket);
        let ack = segs(&frames[frames.len() - 1..])[0];
        assert_eq!((ack.dir, ack.control, ack.len), (Dir::AToB, TcpControl::None, 0));
        (handles, ack.seq, ack.ack.unwrap())
    }

    /// A 4 KiB receive window, and a send buffer for `MESSAGES` unacknowledged
    /// one-segment writes. Each write sent alone occupies one frame; the message
    /// tests keep a full TX ring and pending queue (15 + 32) or more unacknowledged.
    const MESSAGE_SOCKET: tcp::Config =
        tcp::Config { rx_capacity: 4096, tx_capacity: MESSAGES * 1460, mss_cap: None };

    /// A Pair with default Stack configs whose pools hold one `MESSAGE_SOCKET`'s full
    /// windows per side beyond the reserves.
    fn message_pair(eal: &dpdk_smoltcp::Eal, names: [&str; 2]) -> Pair {
        let configs = [config(Side::A), config(Side::B)];
        Pair::with_ports(eal, names, configs, T0, 16, |side, port| {
            let stack = configs[side.index()];
            port.rx_pool.count = pair::pool_count(rx_reserve(port.rx_descriptors, port.rx_burst, stack.rx_staging, port.rx_pool.cache_size), pair::windows(port.mtu, [MESSAGE_SOCKET.rx_capacity]));
            port.frame_pool.count = pair::pool_count(frame_reserve(port.tx_descriptors, stack.tx_pending), pair::windows(port.mtu, [MESSAGE_SOCKET.tx_capacity]));
        })
    }

    /// Drive until `done`, writing `data` from A once in the first app step;
    /// returns the delivered frames.
    fn write_once_until(
        pair: &mut Pair,
        handles: &[TcpHandle; 2],
        data: &[u8],
        mut done: impl FnMut(&mut Stack, &mut Stack) -> bool,
    ) -> Vec<(Dir, Vec<u8>)> {
        let mut frames = Vec::new();
        let mut written = false;
        pair.drive(
            |dir, frame| frames.push((dir, frame.to_vec())),
            |a, b| {
                if !written {
                    assert_eq!(a.tcp_mut(&handles[0]).send_slice(data), Ok(data.len()));
                    written = true;
                    App::Moved
                } else if done(a, b) {
                    App::Done
                } else {
                    App::Idle
                }
            },
        );
        frames
    }

    /// Drive with an idle app until `done`; returns the delivered frames.
    fn until(
        pair: &mut Pair,
        mut done: impl FnMut(&mut Stack, &mut Stack) -> bool,
    ) -> Vec<(Dir, Vec<u8>)> {
        let mut frames = Vec::new();
        pair.drive(
            |dir, frame| frames.push((dir, frame.to_vec())),
            |a, b| if done(a, b) { App::Done } else { App::Idle },
        );
        frames
    }

    /// Read everything B holds, checking it equals `expected`, then that nothing
    /// more is there.
    fn assert_b_reads(pair: &mut Pair, handles: &[TcpHandle; 2], expected: &[u8]) {
        let socket = pair.b.tcp_mut(&handles[1]);
        let buffer = drain_bytes(socket).unwrap();
        assert_eq!(buffer.len(), expected.len());
        assert!(buffer[..expected.len()] == *expected, "received bytes differ");
        assert!(socket.recv().unwrap().is_none());
    }

    fn assert_clean(pair: &Pair) {
        assert_eq!(counts(&pair.a_to_b), (0, 0, 0, 0));
        assert_eq!(counts(&pair.b_to_a), (0, 0, 0, 0));
    }

    /// The links lost frames only to a full RX ring, and at least one did.
    fn assert_ring_overflowed(links: &[&Link]) {
        let mut ring_full = 0;
        for link in links {
            let (pool_empty, full, dropped, held) = counts(link);
            assert_eq!((pool_empty, dropped, held), (0, 0, 0));
            ring_full += full;
        }
        assert!(ring_full > 0, "no RX ring overflow");
    }

    /// Drops the first A→B frame carrying payload.
    fn drop_first_data(link: &mut Link) {
        let mut dropped = false;
        link.impair(move |frame| {
            if !dropped && !segment(frame, Side::A).payload.is_empty() {
                dropped = true;
                Verdict::Drop
            } else {
                Verdict::Deliver
            }
        });
    }

    #[switch_test_support::pinned_test]
    fn dropped_data_segment_retransmitted_deadline_only() {
        with_eal(|eal| {
            let mut pair = new_pair(eal, ["ddsa", "ddsb"]);
            let (handles, a_seq, b_seq) = connect(&mut pair);
            let t = pair.now();
            drop_first_data(&mut pair.a_to_b);
            let data = pattern(1000, 3);

            // The segment sent at `t` is lost and nothing else crosses the wire,
            // so only the clock reaching A's RTO deadline brings the retransmission.
            let frames = write_once_until(&mut pair, &handles, &data, |_, b| {
                b.tcp(&handles[1]).recv_queue() != 0
            });
            assert_eq!(pair.now(), t + RTO);
            assert_eq!(segs(&frames), [seg(Dir::AToB, a_seq, b_seq, TcpControl::Psh, 1000)]);
            assert_eq!(counts(&pair.a_to_b), (0, 0, 1, 0));

            let frames = until(&mut pair, |a, _| a.tcp(&handles[0]).send_queue() == 0);
            assert_eq!(pair.now(), t + RTO + ACK_DELAY);
            assert_eq!(segs(&frames), [seg(Dir::BToA, b_seq, a_seq + 1000, TcpControl::None, 0)]);
            assert_b_reads(&mut pair, &handles, &data);
            assert_eq!(counts(&pair.a_to_b), (0, 0, 1, 0));
            assert_eq!(counts(&pair.b_to_a), (0, 0, 0, 0));
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn reordered_segments_delivered_in_order() {
        with_eal(|eal| {
            let mut pair = new_pair(eal, ["rsda", "rsdb"]);
            let (handles, a_seq, b_seq) = connect(&mut pair);
            let t = pair.now();
            // TCP_NODELAY: the 540-byte remainder follows the first 1460-byte
            // segment immediately, so both are in flight together.
            let mut held = false;
            pair.a_to_b.impair(move |frame| {
                if !held && !segment(frame, Side::A).payload.is_empty() {
                    held = true;
                    Verdict::Hold
                } else {
                    Verdict::Deliver
                }
            });
            let data = pattern(2000, 5);

            let frames = write_once_until(&mut pair, &handles, &data, |a, b| {
                a.tcp(&handles[0]).send_queue() == 0 && b.tcp(&handles[1]).recv_queue() == 2000
            });
            assert_eq!(pair.now(), t);
            assert_eq!(
                segs(&frames),
                [
                    seg(Dir::AToB, a_seq + 1460, b_seq, TcpControl::Psh, 540),
                    seg(Dir::AToB, a_seq, b_seq, TcpControl::None, 1460),
                    // Out of order: immediate duplicate ACK.
                    seg(Dir::BToA, b_seq, a_seq, TcpControl::None, 0),
                    // Gap filled: immediate ACK of both.
                    seg(Dir::BToA, b_seq, a_seq + 2000, TcpControl::None, 0),
                ]
            );
            assert_eq!(counts(&pair.a_to_b), (0, 0, 0, 1));
            assert_eq!(counts(&pair.b_to_a), (0, 0, 0, 0));
            assert_b_reads(&mut pair, &handles, &data);
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn rst_on_abort_closes_peer() {
        with_eal(|eal| {
            let mut pair = new_pair(eal, ["rsta", "rstb"]);
            let (handles, a_seq, b_seq) = connect(&mut pair);
            let t = pair.now();

            let mut aborted = false;
            let mut frames = Vec::new();
            pair.drive(
                |dir, frame| frames.push((dir, frame.to_vec())),
                |a, b| {
                    if !aborted {
                        a.abort(&handles[0]);
                        assert_eq!(a.tcp(&handles[0]).state(), State::Closed);
                        aborted = true;
                        App::Moved
                    } else if b.tcp(&handles[1]).state() == State::Closed {
                        App::Done
                    } else {
                        App::Idle
                    }
                },
            );
            assert_eq!(pair.now(), t);
            // One RST, unanswered.
            assert_eq!(segs(&frames), [seg(Dir::AToB, a_seq, b_seq, TcpControl::Rst, 0)]);
            // Upstream: a reset socket with nothing buffered reports InvalidState
            // (not Finished: no FIN was received) for recv and send.
            let socket = pair.b.tcp_mut(&handles[1]);
            assert!(matches!(socket.recv(), Err(RecvError::InvalidState)));
            assert_eq!(socket.send_slice(b"x"), Err(SendError::InvalidState));
            assert_eq!((pair.a.poll_at(), pair.b.poll_at()), (None, None));
            assert_clean(&pair);
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn data_then_close_drains_before_finished() {
        with_eal(|eal| {
            let mut pair = new_pair(eal, ["fina", "finb"]);
            let (handles, _, _) = connect(&mut pair);
            let data = pattern(3000, 6);

            let mut closed = false;
            pair.drive(
                |_, _| {},
                |a, b| {
                    if !closed {
                        assert_eq!(a.tcp_mut(&handles[0]).send_slice(&data), Ok(data.len()));
                        a.close(&handles[0]);
                        let socket = a.tcp(&handles[0]);
                        assert_eq!(
                            (socket.state(), socket.send_queue()),
                            (State::FinWait1, data.len())
                        );
                        closed = true;
                        App::Moved
                    // Data and FIN fit the first flight, so B's ACK of the FIN is
                    // still in flight when B reaches CloseWait: wait for A to take it.
                    } else if b.tcp(&handles[1]).state() == State::CloseWait
                        && a.tcp(&handles[0]).state() == State::FinWait2
                    {
                        App::Done
                    } else {
                        App::Idle
                    }
                },
            );
            // B has the FIN and every byte, none read yet.
            assert_eq!(pair.b.tcp(&handles[1]).recv_queue(), data.len());

            let socket = pair.b.tcp_mut(&handles[1]);
            let mut read = Vec::new();
            let error = loop {
                match socket.recv() {
                    Ok(Some(frame)) => {
                        let mut offset = 0;
                        let mut buffer = [0; 700];
                        while offset < frame.payload().len() {
                            let count = buffer.len().min(frame.payload().len() - offset);
                            assert!(count > 0);
                            buffer[..count].copy_from_slice(&frame.payload()[offset..offset + count]);
                            read.extend_from_slice(&buffer[..count]);
                            offset = offset.checked_add(count).expect("frame offset exceeds usize");
                        }
                    }
                    Ok(None) => panic!("FIN socket still has buffered bytes"),
                    Err(error) => break error,
                }
            };
            assert_eq!((read.len(), error), (data.len(), RecvError::Finished));
            assert!(read == data, "received bytes differ");
            assert_clean(&pair);
            assert_eq!(pair.close(), 0);
        });
    }

    /// Bulk socket buffers each way.
    const BULK: usize = 64 * 1024;

    /// Turn reports over the rounds of a bulk transfer, per side.
    #[derive(Debug, Default)]
    struct Pressure {
        max_tx_pending: [usize; 2],
    }

    impl Pressure {
        fn record(&mut self, round: &Round) {
            for (i, turn) in [round.a, round.b].iter().enumerate() {
                self.max_tx_pending[i] = self.max_tx_pending[i].max(turn.tx_pending);
            }
        }
    }

    /// Everything each side can read now, appended; whether anything was.
    fn read_all(
        a: &mut Stack,
        b: &mut Stack,
        handles: &[TcpHandle; 2],
        received: &mut [Vec<u8>; 2],
    ) -> bool {
        let mut moved = false;
        for (i, stack) in [a, b].into_iter().enumerate() {
            let socket = stack.tcp_mut(&handles[i]);
            let bytes = drain_bytes(socket).unwrap();
            moved |= !bytes.is_empty();
            received[i].extend_from_slice(&bytes);
        }
        moved
    }

    /// Both sides keep their send buffers full with `data` and read what
    /// arrives, under `drive_rounds` (its round cap and clock rule), recording
    /// every round's Turns until both have everything.
    fn bulk(pair: &mut Pair, handles: &[TcpHandle; 2], data: &[Vec<u8>; 2]) -> ([Vec<u8>; 2], Pressure) {
        let mut sent = [0; 2];
        let mut received = [Vec::new(), Vec::new()];
        let mut pressure = Pressure::default();
        pair.drive_rounds(
            |_, _| {},
            |round, a, b| {
                pressure.record(round);
                let mut moved = false;
                for (i, stack) in [&mut *a, &mut *b].into_iter().enumerate() {
                    let wrote = stack.tcp_mut(&handles[i]).send_slice(&data[i][sent[i]..]).unwrap();
                    sent[i] += wrote;
                    moved |= wrote > 0;
                }
                moved |= read_all(a, b, handles, &mut received);
                if received[0].len() == data[1].len() && received[1].len() == data[0].len() {
                    App::Done
                } else if moved {
                    App::Moved
                } else {
                    App::Idle
                }
            },
        );
        (received, pressure)
    }

    #[switch_test_support::pinned_test]
    fn bidirectional_bulk_with_minimal_pools_no_deadlock() {
        with_eal(|eal| {
            // The TX pool covers 16 descriptors and Q = 16 pending slots: 32 mbufs.
            // The RX pool is the reserve plus one 64 KiB socket's full window.
            // Q = 16: measured, Q <= 8 never overflows a receiver's RX ring (a
            // sender's turn then fits in the ring, the receiver drains at most an
            // 8-frame burst per turn) and nothing stays pending; Q >= 9 does.
            // S = 1 is excluded: measured at Q = 16 with an 18-mbuf RX pool,
            // both directions complete but no turn ends with frames pending (max_tx_pending
            // [0, 0], 3 of 3 runs), so the pending assertion below cannot hold.
            const Q: usize = 16;
            const S: usize = 8;
            let sized = |side| StackConfig {
                max_udp_sockets: 0,
                rx_staging: S,
                tx_pending: Q,
                ..config(side)
            };
            let mut pair = Pair::with_pools(
                eal,
                ["blka", "blkb"],
                [sized(Side::A), sized(Side::B)],
                T0,
                16,
                pair::pool_count(rx_reserve(16, 8, S, 8), pair::windows(1500, [BULK])),
                tx_reserve(16, Q) as u32,
                pair::pool_count(frame_reserve(16, Q), pair::windows(1500, [BULK])),
            );
            // 64 KiB buffers each way allow flights larger than one ring.
            let (handles, _) = establish_sized(&mut pair, Side::A, BULK);
            let data = [pattern(4 * BULK, 7), pattern(4 * BULK, 8)];

            let (received, pressure) = bulk(&mut pair, &handles, &data);
            assert!(received[0] == data[1], "B→A bytes differ");
            assert!(received[1] == data[0], "A→B bytes differ");
            // RX rings overflow; the links never find an RX pool empty.
            assert_ring_overflowed(&[&pair.a_to_b, &pair.b_to_a]);
            // Some turn ends with frames pending. A flush repeats bursts until
            // the ring is full, so a turn ends pending only if it queued more than
            // the 15 free slots; the ring losses keep at least one side's cwnd
            // below that. Measured max_tx_pending [A, B]: Q = 9 and 12 [0, 0];
            // Q = 16, 24, 32, 64 [0, 1]; also [0, 1] with 128 and 256 KiB buffers.
            // `bidirectional_bulk_lossless_small_rings_both_sides_stay_pending`
            // covers both sides pending.
            assert!(pressure.max_tx_pending.iter().any(|&pending| pending > 0), "{pressure:?}");
            // Ingress never blocks. Each round the link empties a side's TX ring,
            // so a turn's opening flush has 15 free slots for the <= Q = 16
            // packets the previous turn left pending and leaves <= 1; each of
            // <= S = 8 staged frames reserves one more, so pending <= 9 < Q and TX
            // in use <= 15 + 9 < P_tx.
            // The bulk stops as soon as every byte arrived; the receivers' last ACKs can
            // still be on the wire then. Let them land before checking nothing is left.
            pair.drive_rounds(|_, _| {}, |last, _, _| if last.moved() { App::Moved } else { App::Done });
            assert_eq!(pair.close(), 0);
        });
    }

    const MESSAGE: usize = 16;
    const MESSAGES: usize = 128;
    #[switch_test_support::pinned_test]
    fn rto_while_wire_paused_then_resume() {
        with_eal(|eal| {
            let mut pair = message_pair(eal, ["rpa", "rpb"]);
            let (handles, a_seq, _) = connect_with(&mut pair, MESSAGE_SOCKET);
            // Each 16-byte write is its own segment, enough of them to fill A's
            // TX ring and pending queue within a 4 KiB window.
            let total = 8 + 47;
            let data = pattern(total * MESSAGE, 13);
            let mut sent = 0;
            let mut write = |a: &mut Stack, upto: usize| {
                if sent < upto * MESSAGE {
                    let message = &data[sent..sent + MESSAGE];
                    assert_eq!(a.tcp_mut(&handles[0]).send_slice(message), Ok(MESSAGE));
                    sent += MESSAGE;
                    true
                } else {
                    false
                }
            };

            // Eight messages delivered, read and acknowledged. B reads as they
            // arrive.
            let mut received = Vec::new();
            pair.drive(
                |_, _| {},
                |a, b| {
                    let buffer = drain_bytes(b.tcp_mut(&handles[1])).unwrap();
                    let read = buffer.len();
                    received.extend_from_slice(&buffer[..read]);
                    if write(a, 8) || read > 0 {
                        App::Moved
                    } else if received.len() == 8 * MESSAGE && a.tcp(&handles[0]).send_queue() == 0 {
                        App::Done
                    } else {
                        App::Idle
                    }
                },
            );
            assert_eq!(pair.b.tcp(&handles[1]).rx_refused_segments(), 0);
            assert_eq!(pair.in_use()[1].0, 0);
            let t = pair.now();

            // Paused: 47 more fill A's TX ring (15) and pending queue (32); all
            // are in flight as far as A's socket knows.
            pair.a_to_b.paused = true;
            for _ in 0..47 {
                assert!(write(&mut pair.a, total));
                pair.round(|_, _| panic!("paused link delivered a frame"));
            }
            // The 47 segments are frame-pool frames; A's TX pool is idle.
            assert_eq!((pair.in_use()[0], pair.frame_in_use()[0]), ((0, 0), 47));
            // RTT samples are 0 µs or B's 10 ms delayed ACK, so the RTO is SRTT plus the
            // 50 ms floor: from RTO to RTO + ACK_DELAY.
            let latest = ceil_ms(t + RTO + ACK_DELAY);
            assert!(matches!(pair.a.poll_at(), Some(p) if p > t && p <= latest));

            let full = Turn {
                rx_received: 0,
                rx_rejected: 0,
                rx_processed: 0,
                rx_staged: 0,
                tx_accepted: 0,
                tx_pending: 32,
            };
            let early = pair.round_at(t + RTO - Duration::from_micros(1), |_, _| {
                panic!("paused link delivered a frame")
            });
            assert_eq!(early.a, full);
            // The RTO fires: the retransmission finds the pending queue full, so
            // the turn queues nothing and A wants to send again now. poll_at may
            // name a timer-wheel boundary before the deadline first.
            loop {
                let at = pair.a.poll_at().expect("RTO deadline");
                assert!(at > pair.now() && at <= latest, "{at}");
                let turn = pair.round_at(at, |_, _| panic!("paused link delivered a frame"));
                assert_eq!(turn.a, full);
                if pair.a.poll_at() == Some(pair.now()) {
                    break;
                }
            }
            assert_eq!((pair.in_use()[0], pair.frame_in_use()[0]), ((0, 0), 47));

            pair.a_to_b.paused = false;
            let mut frames = Vec::new();
            pair.drive(
                |dir, frame| {
                    if dir == Dir::AToB {
                        frames.push((dir, frame.to_vec()));
                    }
                },
                |a, b| {
                    let buffer = drain_bytes(b.tcp_mut(&handles[1])).unwrap();
                    let read = buffer.len();
                    received.extend_from_slice(&buffer[..read]);
                    if received.len() == data.len() && a.tcp(&handles[0]).send_queue() == 0 {
                        App::Done
                    } else if read > 0 {
                        App::Moved
                    } else {
                        App::Idle
                    }
                },
            );
            // With the eight read before the pause, this is every message.
            assert!(received == data, "received bytes differ");
            // Some data arrived before the paused link's ring overflowed. Confirm the sender
            // retransmitted data, and the receiver recovered the complete stream above.
            let mut furthest = a_seq + 8 * MESSAGE;
            let mut retransmitted = Vec::new();
            for s in segs(&frames).into_iter().filter(|s| s.len > 0) {
                if s.seq < furthest {
                    retransmitted.push((s.seq - a_seq, s.len));
                }
                if s.seq + s.len > furthest {
                    furthest = s.seq + s.len;
                }
            }
            let first = retransmitted.first().map(|&(offset, _)| offset);
            assert_eq!(first, Some(8 * MESSAGE), "{retransmitted:?}");
            // On resume B's RX ring overflows; TCP recovers the losses.
            assert_ring_overflowed(&[&pair.a_to_b]);
            assert_eq!(pair.close(), 0);
        });
    }

}

mod stack_turn {
    use dpdk_smoltcp::smoltcp::iface::PathMtu;
    use dpdk_smoltcp::smoltcp::time::{Duration, Instant};
    use dpdk_smoltcp::smoltcp::wire::{ArpOperation, EthernetAddress, Ipv4Address, Ipv4Cidr};
    use dpdk_smoltcp::{
        Port, Stack, StackConfig, StackError, Turn, DEFAULT_NEIGHBOR_CAPACITY,
    };

    use switch_test_kit::{ring_port, with_eal};
    use ring_port::{arp, RingPort};

    const OURS: EthernetAddress = EthernetAddress([0x02, 0, 0, 0, 0, 0x01]);
    const OUR_IP: Ipv4Address = Ipv4Address::new(10, 0, 0, 1);
    const T: Instant = Instant::from_millis_const(10);

    const IDLE: Turn = Turn {
        rx_received: 0,
        rx_rejected: 0,
        rx_processed: 0,
        rx_staged: 0,
        tx_accepted: 0,
        tx_pending: 0,
    };

    fn peer(i: u8) -> (EthernetAddress, Ipv4Address) {
        (EthernetAddress([0x02, 0, 0, 0, 1, i]), Ipv4Address::new(10, 0, 0, 10 + i))
    }

    fn request(i: u8) -> Vec<u8> {
        arp(
            ArpOperation::Request,
            EthernetAddress::BROADCAST,
            peer(i),
            (EthernetAddress([0; 6]), OUR_IP),
        )
    }

    fn reply(i: u8) -> Vec<u8> {
        arp(ArpOperation::Reply, peer(i).0, (OURS, OUR_IP), peer(i))
    }

    fn requests(ids: std::ops::Range<u8>) -> Vec<Vec<u8>> {
        ids.map(request).collect()
    }

    fn replies(ids: std::ops::Range<u8>) -> Vec<Vec<u8>> {
        ids.map(reply).collect()
    }

    fn config(rx_staging: usize, tx_pending: usize) -> StackConfig<'static> {
        StackConfig {
            max_udp_sockets: 0,
            ethernet: OURS,
            ipv4: Ipv4Cidr::new(OUR_IP, 24),
            gateway: None,
            paths: &[],
            owned_ipv4: &[],
            random_seed: 1,
            neighbor_capacity: DEFAULT_NEIGHBOR_CAPACITY,
            max_sockets: 1,
            rx_staging,
            tx_pending,
        }
    }

    fn stack(port: Port, config: StackConfig<'_>) -> Stack {
        match Stack::new(port, config, T) {
            Ok(stack) => stack,
            Err((_, error)) => panic!("{error}"),
        }
    }

    /// Both rings already drained by the test; every buffer is back.
    fn finish(fixture: RingPort, stack: Stack) {
        let port = stack.into_port();
        assert_eq!(fixture.in_use(), (0, 0));
        port.try_close().unwrap();
        fixture.close();
    }

    #[switch_test_support::pinned_test]
    fn backward_time_rejected_without_work() {
        with_eal(|eal| {
            // TX ring holds 3, so 2 of 5 replies stay pending.
            let fixture = RingPort::new("bk", 16, 4);
            let mut stack = stack(fixture.open(eal), config(8, 8));
            // `new`'s time is the first floor.
            let before_start = T - Duration::from_micros(1);
            assert_eq!(
                stack.turn(before_start, 8),
                Err(StackError::TimeWentBackwards { last: T, now: before_start })
            );

            let later = T + Duration::from_millis(10);
            fixture.inject(&requests(0..5));
            assert_eq!(
                stack.turn(later, 8),
                Ok(Turn {
                    rx_received: 5,
                    rx_processed: 5,
                    tx_accepted: 3,
                    tx_pending: 2,
                    ..IDLE
                })
            );
            assert_eq!(fixture.take_tx(), replies(0..3));

            // The floor is now the latest turn's time, not `new`'s.
            fixture.inject(&[request(5)]);
            assert_eq!(fixture.in_use(), (1, 2));
            let between = T + Duration::from_millis(5);
            assert_eq!(
                stack.turn(between, 8),
                Err(StackError::TimeWentBackwards { last: later, now: between })
            );
            // No flush, no burst: TX ring empty, the frame still on the RX ring.
            assert!(fixture.take_tx().is_empty());
            assert_eq!(fixture.in_use(), (1, 2));

            assert_eq!(
                stack.turn(later, 8),
                Ok(Turn {
                    rx_received: 1,
                    rx_processed: 1,
                    tx_accepted: 3,
                    ..IDLE
                })
            );
            assert_eq!(fixture.take_tx(), replies(3..6));
            finish(fixture, stack);
        });
    }

    #[switch_test_support::pinned_test]
    fn ingress_budget_bounds_processing_rest_staged() {
        with_eal(|eal| {
            let fixture = RingPort::new("budget", 16, 16);
            let mut stack = stack(fixture.open(eal), config(8, 8));
            fixture.inject(&requests(0..6));
            assert_eq!(
                stack.turn(T, 4),
                Ok(Turn {
                    rx_received: 6,
                    rx_processed: 4,
                    rx_staged: 2,
                    tx_accepted: 4,
                    ..IDLE
                })
            );
            assert_eq!(fixture.take_tx(), replies(0..4));
            assert_eq!(fixture.in_use(), (2, 0));
            assert_eq!(
                stack.turn(T, 4),
                Ok(Turn {
                    rx_processed: 2,
                    tx_accepted: 2,
                    ..IDLE
                })
            );
            assert_eq!(fixture.take_tx(), replies(4..6));
            finish(fixture, stack);
        });
    }

    #[switch_test_support::pinned_test]
    fn undrained_tx_ring_drops_replies_and_never_blocks_ingress() {
        with_eal(|eal| {
            // TX ring holds 3, pending holds 2: replies past that are dropped, and every
            // request is still processed in the turn it arrives.
            let fixture = RingPort::new("blocked", 16, 4);
            let mut stack = stack(fixture.open(eal), config(8, 2));
            fixture.inject(&requests(0..8));
            let turn = stack.turn(T, 8).unwrap();
            assert_eq!((turn.rx_received, turn.rx_processed, turn.rx_staged), (8, 8, 0));
            assert_eq!(fixture.in_use().0, 0);
            // The peer is not draining: further turns receive nothing and send nothing.
            for _ in 0..3 {
                let turn = stack.turn(T, 8).unwrap();
                assert_eq!((turn.rx_processed, turn.rx_staged, turn.tx_accepted), (0, 0, 0));
            }
            let mut sent = fixture.take_tx();
            loop {
                let turn = stack.turn(T, 8).unwrap();
                let more = fixture.take_tx();
                if more.is_empty() && turn.tx_pending == 0 {
                    break;
                }
                sent.extend(more);
            }
            assert!((2..8).contains(&sent.len()), "{} replies sent", sent.len());
            assert_eq!(sent, replies(0..sent.len() as u8));
            finish(fixture, stack);
        });
    }

    #[switch_test_support::pinned_test]
    fn invalid_config_returns_port() {
        with_eal(|eal| {
            let fixture = RingPort::new("invalid", 16, 16);
            let mut port = fixture.open(eal);
            let identity = format!("{port:?}");
            let valid = config(8, 8);
            let host_bits = [PathMtu { prefix: Ipv4Cidr::new(OUR_IP, 24), mtu: 1500 }];
            let duplicate = [PathMtu { prefix: Ipv4Cidr::new(OUR_IP, 32), mtu: 1500 }; 2];
            let too_small = [PathMtu { prefix: Ipv4Cidr::new(OUR_IP, 32), mtu: 87 }];
            let cases = [
                (StackConfig { paths: &host_bits, ..valid }, "path prefix has host bits set"),
                (StackConfig { paths: &duplicate, ..valid }, "duplicate path prefix"),
                (
                    StackConfig { paths: &too_small, ..valid },
                    "path MTU must be at least 88 (48-byte minimum TCP MSS + 40 bytes of headers)",
                ),
                (
                    StackConfig {
                        max_udp_sockets: 0,
                        ethernet: EthernetAddress([0x01, 0, 0x5e, 0, 0, 1]),
                        ..valid
                    },
                    "Ethernet address must be unicast",
                ),
                (
                    StackConfig {
                        max_udp_sockets: 0,
                        ethernet: EthernetAddress::BROADCAST,
                        ..valid
                    },
                    "Ethernet address must be unicast",
                ),
                (
                    StackConfig {
                        max_udp_sockets: 0,
                        ethernet: EthernetAddress([0; 6]),
                        ..valid
                    },
                    "Ethernet address must be nonzero",
                ),
                (
                    StackConfig {
                        max_udp_sockets: 0,
                        ipv4: Ipv4Cidr::new(Ipv4Address::BROADCAST, 24),
                        ..valid
                    },
                    "IPv4 address must be unicast",
                ),
                (
                    StackConfig {
                        max_udp_sockets: 0,
                        ipv4: Ipv4Cidr::new(Ipv4Address::new(224, 0, 0, 1), 24),
                        ..valid
                    },
                    "IPv4 address must be unicast",
                ),
                (
                    StackConfig {
                        max_udp_sockets: 0,
                        ipv4: Ipv4Cidr::new(Ipv4Address::UNSPECIFIED, 24),
                        ..valid
                    },
                    "IPv4 address must be unicast",
                ),
                (
                    StackConfig {
                        max_udp_sockets: 0,
                        max_sockets: 0,
                        ..valid
                    },
                    "max_sockets must be positive",
                ),
                (
                    StackConfig {
                        max_udp_sockets: 0,
                        rx_staging: 0,
                        ..valid
                    },
                    "rx_staging must be positive",
                ),
                (
                    StackConfig {
                        max_udp_sockets: 0,
                        tx_pending: 0,
                        ..valid
                    },
                    "tx_pending must be positive",
                ),
            ];
            for (config, reason) in cases {
                port = match Stack::new(port, config, T) {
                    Err((port, error)) => {
                        assert_eq!(error, StackError::InvalidConfig(reason));
                        assert_eq!(format!("{port:?}"), identity);
                        port
                    }
                    Ok(_) => panic!("accepted invalid config: {reason}"),
                };
            }
            let before_zero = Instant::ZERO - Duration::from_micros(1);
            port = match Stack::new(port, valid, before_zero) {
                Err((port, error)) => {
                    assert_eq!(error, StackError::InvalidConfig("start time must be >= 0"));
                    assert_eq!(format!("{port:?}"), identity);
                    port
                }
                Ok(_) => panic!("accepted negative start time"),
            };
            // Still a working Port: the valid config builds a Stack on it.
            let stack = stack(port, valid);
            finish(fixture, stack);
        });
    }

    #[switch_test_support::pinned_test]
    fn stack_drop_releases_queues_before_port_close() {
        with_eal(|eal| {
            // TX ring holds 3; budget 4 leaves 2 staged and 1 pending.
            let fixture = RingPort::new("drop", 16, 4);
            let mut stack = stack(fixture.open(eal), config(8, 4));
            fixture.inject(&requests(0..3));
            fixture.inject_foreign(&request(3));
            fixture.inject(&requests(4..7));
            assert_eq!(
                stack.turn(T, 4),
                Ok(Turn {
                    rx_received: 6,
                    rx_rejected: 1,
                    rx_processed: 4,
                    rx_staged: 2,
                    tx_accepted: 3,
                    tx_pending: 1,
                })
            );
            assert_eq!(fixture.take_tx(), vec![reply(0), reply(1), reply(2)]);
            assert_eq!(fixture.in_use(), (2, 1));
            // Implicit drop: Port cleanup releases both pools only if every staged
            // and pending packet already returned.
            drop(stack);
            assert!(!fixture.pools_exist());
            fixture.close();
        });
    }
}

mod stack_sockets {
    
    use dpdk_smoltcp::TcpHandle;
    use dpdk_smoltcp::smoltcp::phy::ChecksumCapabilities;
    use dpdk_smoltcp::smoltcp::socket::tcp::{self, State};
    use dpdk_smoltcp::smoltcp::time::{Duration, Instant};
    use dpdk_smoltcp::smoltcp::wire::{
        ArpOperation, EthernetAddress, EthernetFrame, EthernetProtocol, EthernetRepr, IpAddress,
        IpEndpoint, IpProtocol, Ipv4Address, Ipv4Cidr, Ipv4Packet, Ipv4Repr, TcpControl, TcpPacket,
        TcpRepr, TcpSeqNumber, TcpTimestampRepr,
    };
    use dpdk_smoltcp::rx_reserve;
    use dpdk_smoltcp::{AddTcpError, Port, Stack, StackConfig, Turn, DEFAULT_NEIGHBOR_CAPACITY};

    use switch_test_kit::pair::{self, ceil_ms, App, Pair, Side};
    use switch_test_kit::{ring_port, with_eal};
    use ring_port::{arp, RingPort};

    const OURS: EthernetAddress = EthernetAddress([0x02, 0, 0, 0, 0, 0x01]);
    const OUR_IP: Ipv4Address = Ipv4Address::new(10, 0, 0, 1);
    const PEER: EthernetAddress = EthernetAddress([0x02, 0, 0, 0, 0, 0x02]);
    const PEER_IP: Ipv4Address = Ipv4Address::new(10, 0, 0, 2);
    const LOCAL_PORT: u16 = 49152;
    const REMOTE_PORT: u16 = 80;
    const T0: Instant = Instant::from_millis_const(5_000);

    const IDLE: Turn = Turn {
        rx_received: 0,
        rx_rejected: 0,
        rx_processed: 0,
        rx_staged: 0,
        tx_accepted: 0,
        tx_pending: 0,
    };

    fn stack(port: Port, max_sockets: usize, tx_pending: usize) -> Stack {
        let config = StackConfig {
            max_udp_sockets: 0,
            ethernet: OURS,
            ipv4: Ipv4Cidr::new(OUR_IP, 24),
            gateway: None,
            paths: &[],
            owned_ipv4: &[],
            random_seed: 1,
            neighbor_capacity: DEFAULT_NEIGHBOR_CAPACITY,
            max_sockets,
            rx_staging: 8,
            tx_pending,
        };
        match Stack::new(port, config, T0) {
            Ok(stack) => stack,
            Err((_, error)) => panic!("{error}"),
        }
    }

    fn tcp_socket() -> tcp::Config {
        pair::tcp_socket_sized(4096)
    }

    fn remote() -> IpEndpoint {
        IpEndpoint::new(PEER_IP.into(), REMOTE_PORT)
    }

    /// Our ARP request for the peer, as smoltcp emits it.
    fn who_has_peer() -> Vec<u8> {
        arp(
            ArpOperation::Request,
            EthernetAddress::BROADCAST,
            (OURS, OUR_IP),
            (EthernetAddress::BROADCAST, PEER_IP),
        )
    }

    /// The TCP segment in one of our frames to the peer.
    fn segment(frame: &[u8]) -> TcpRepr<'_> {
        let eth = EthernetFrame::new_checked(frame).unwrap();
        assert_eq!(
            (eth.src_addr(), eth.dst_addr(), eth.ethertype()),
            (OURS, PEER, EthernetProtocol::Ipv4)
        );
        let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
        let ip_repr = Ipv4Repr::parse(&ip, &ChecksumCapabilities::default()).unwrap();
        assert_eq!(
            (ip_repr.src_addr, ip_repr.dst_addr, ip_repr.next_header),
            (OUR_IP, PEER_IP, IpProtocol::Tcp)
        );
        let tcp = TcpPacket::new_checked(ip.payload()).unwrap();
        TcpRepr::parse(
            &tcp,
            &IpAddress::Ipv4(OUR_IP),
            &IpAddress::Ipv4(PEER_IP),
            &ChecksumCapabilities::default(),
        )
        .unwrap()
    }

    /// One frame from the peer carrying `tcp`.
    fn from_peer(tcp: &TcpRepr<'_>) -> Vec<u8> {
        let caps = ChecksumCapabilities::default();
        let eth = EthernetRepr {
            src_addr: PEER,
            dst_addr: OURS,
            ethertype: EthernetProtocol::Ipv4,
        };
        let ip = Ipv4Repr {
            src_addr: PEER_IP,
            dst_addr: OUR_IP,
            next_header: IpProtocol::Tcp,
            payload_len: tcp.buffer_len(),
            hop_limit: 64,
        };
        let mut bytes = vec![0; eth.buffer_len() + ip.buffer_len() + tcp.buffer_len()];
        let mut frame = EthernetFrame::new_unchecked(&mut bytes);
        eth.emit(&mut frame);
        let mut packet = Ipv4Packet::new_unchecked(frame.payload_mut());
        ip.emit(&mut packet, &caps);
        tcp.emit(
            &mut TcpPacket::new_unchecked(packet.payload_mut()),
            &IpAddress::Ipv4(PEER_IP),
            &IpAddress::Ipv4(OUR_IP),
            &caps,
        );
        bytes
    }

    fn finish(fixture: RingPort, stack: Stack) {
        assert!(fixture.take_tx().is_empty());
        let port = stack.into_port();
        assert_eq!(fixture.in_use(), (0, 0));
        port.try_close().unwrap();
        fixture.close();
    }

    #[switch_test_support::pinned_test]
    fn removed_tcp_frame_keeps_its_rx_mbuf_until_dropped() {
        held_tcp_frame_after_removal(false);
    }

    fn held_tcp_frame_after_removal(reap: bool) {
        with_eal(|eal| {
            let configs = [Side::A, Side::B].map(|side| StackConfig {
                max_udp_sockets: 0,
                max_sockets: 1,
                ..pair::config(side)
            });
            let reserve = rx_reserve(16, 8, configs[0].rx_staging, 8);
            let pool = u32::try_from(reserve + 6).unwrap();
            let names = if reap { ["rxreapa", "rxreapb"] } else { ["rxhelda", "rxheldb"] };
            let mut pair = Pair::with_pools(eal, names, configs, pair::T0, 16, pool, 63, 63);
            let ([client, server], _) = pair::establish(&mut pair, Side::A);
            let idle = pair.in_use()[1].0;
            pair.a.tcp_mut(&client).set_ack_delay(None);
            pair.b.tcp_mut(&server).set_ack_delay(None);
            assert_eq!(pair.a.tcp_mut(&client).send_slice(b"held"), Ok(4));
            pair.drive(|_, _| {}, |a, b| {
                if b.tcp(&server).recv_queue() == 4 && a.tcp(&client).send_queue() == 0 {
                    App::Done
                } else {
                    App::Idle
                }
            });
            let frame = pair.b.tcp_mut(&server).recv().unwrap().unwrap();
            assert_eq!(frame.payload(), b"held");
            if reap {
                pair.a.close(&client);
                pair.drive(|_, _| {}, |_, b| {
                    if b.tcp(&server).state() == State::CloseWait { App::Done } else { App::Idle }
                });
                drop(server);
                let mut fins = 0;
                let mut resets = 0;
                for _ in 0..8 {
                    pair.round(|dir, bytes| {
                        if dir == pair::Dir::BToA {
                            match pair::segment(bytes, Side::B).control {
                                TcpControl::Fin => fins += 1,
                                TcpControl::Rst => resets += 1,
                                _ => {}
                            }
                        }
                    });
                }
                assert_eq!((fins, resets), (1, 0));
                assert_eq!(pair.a.tcp(&client).state(), State::TimeWait);
            } else {
                pair.b.remove_tcp(server);
            }
            assert_eq!(pair.in_use()[1].0, idle + 1, "the held frame keeps its RX mbuf");
            let replacement = pair.b.add_tcp(tcp_socket()).unwrap();
            assert_eq!(frame.payload(), b"held");
            drop(frame);
            assert_eq!(pair.in_use()[1].0, idle);
            drop(replacement);
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn remove_tcp_frees_one_slot_and_unread_mbufs_without_sending() {
        with_eal(|eal| {
            let configs = [Side::A, Side::B].map(|side| StackConfig {
                max_udp_sockets: 0,
                max_sockets: 1,
                ..pair::config(side)
            });
            let reserve = rx_reserve(16, 8, configs[0].rx_staging, 8);
            let pool = u32::try_from(reserve + 6).unwrap();
            let mut pair = Pair::with_pools(eal, ["rxrm1a", "rxrm1b"], configs, pair::T0, 16, pool, 63, 63);
            let ([client, server], _) = pair::establish(&mut pair, Side::A);
            let idle = pair.in_use()[1].0;
            pair.b.tcp_mut(&server).set_ack_delay(None);
            assert_eq!(pair.a.tcp_mut(&client).send_slice(b"unread"), Ok(6));
            pair.drive(
                |_, _| {},
                |a, b| {
                    if b.tcp(&server).recv_queue() == 6 && a.tcp(&client).send_queue() == 0 {
                        App::Done
                    } else {
                        App::Idle
                    }
                },
            );
            assert_eq!(pair.b.tcp(&server).state(), State::Established);
            assert_eq!(pair.in_use()[1].0, idle + 1);
            assert_eq!(pair.drain_tx(Side::B, |_| {}), 0);
            assert!(matches!(pair.b.add_tcp(tcp_socket()), Err(AddTcpError::SocketsFull(config)) if config == tcp_socket()));
            pair.b.remove_tcp(server);
            assert_eq!(pair.in_use()[1].0, idle);
            assert_eq!(pair.drain_tx(Side::B, |_| {}), 0);
            assert_eq!(pair.b.send().unwrap().tx_accepted, 0);
            assert_eq!(pair.drain_tx(Side::B, |_| {}), 0);
            let replacement = pair.b.add_tcp(tcp_socket()).unwrap();
            assert_eq!(pair.b.tcp(&replacement).recv_capacity(), 4096);
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn socket_capacity_refused_then_slot_reused() {
        with_eal(|eal| {
            let fixture = RingPort::new("cap", 16, 16);
            let mut port_config = fixture.config();
            port_config.rx_pool.count = u32::try_from(
                rx_reserve(port_config.rx_descriptors, port_config.rx_burst, 8, port_config.rx_pool.cache_size) + 12,
            )
            .unwrap();
            let mut stack = stack(fixture.open_with(eal, port_config), 2, 4);
            let first = stack.add_tcp(tcp_socket()).unwrap();
            stack.listen(&first, 1001).unwrap();
            let second = stack.add_tcp(tcp_socket()).unwrap();
            stack.listen(&second, 1002).unwrap();
            let config = tcp::Config { tx_capacity: 1234, mss_cap: Some(1460), ..tcp_socket() };
            let AddTcpError::SocketsFull(refused) = stack.add_tcp(config).unwrap_err();
            assert_eq!(refused, config);

            let first_slot = first.to_string();
            let first_socket = format!("{first:?}");
            stack.remove_tcp(first);
            let reused = stack.add_tcp(refused).unwrap();
            stack.listen(&reused, 1003).unwrap();
            assert_eq!(reused.to_string(), first_slot);
            assert_ne!(format!("{reused:?}"), first_socket);
            assert_eq!(stack.tcp(&reused).listen_endpoint().port, 1003);
            assert_eq!(stack.tcp(&second).listen_endpoint().port, 1002);

            // Full again: the storage did not grow.
            let AddTcpError::SocketsFull(refused) = stack.add_tcp(config).unwrap_err();
            assert_eq!(refused, config);
            assert_eq!(stack.turn(T0, 8), Ok(IDLE));
            finish(fixture, stack);
        });
    }

    /// Connected socket `handle` reaches Established against a peer without
    /// timestamps; returns (our ISN, peer ISN, our SYN's timestamp option). The
    /// first turn has ingress budget 1, spent on the peer's ARP request: egress
    /// still runs and sends the SYN.
    fn handshake(
        fixture: &RingPort,
        stack: &mut Stack,
        handle: &TcpHandle,
    ) -> (TcpSeqNumber, TcpSeqNumber, Option<TcpTimestampRepr>) {
        fixture.inject(&[arp(
            ArpOperation::Request,
            EthernetAddress::BROADCAST,
            (PEER, PEER_IP),
            (EthernetAddress([0; 6]), OUR_IP),
        )]);
        assert_eq!(
            stack.turn(T0, 1),
            Ok(Turn {
                rx_received: 1,
                rx_processed: 1,
                tx_accepted: 2,
                ..IDLE
            })
        );
        let sent = fixture.take_tx();
        assert_eq!(sent.len(), 2);
        assert_eq!(
            sent[0],
            arp(ArpOperation::Reply, PEER, (OURS, OUR_IP), (PEER, PEER_IP))
        );
        let syn = segment(&sent[1]);
        assert_eq!(
            (syn.src_port, syn.dst_port, syn.control, syn.ack_number),
            (LOCAL_PORT, REMOTE_PORT, TcpControl::Syn, None)
        );
        let isn = syn.seq_number;

        let peer_isn = TcpSeqNumber(7_000);
        fixture.inject(&[from_peer(&TcpRepr {
            src_port: REMOTE_PORT,
            dst_port: LOCAL_PORT,
            control: TcpControl::Syn,
            seq_number: peer_isn,
            ack_number: Some(isn + 1),
            window_len: 65535,
            window_scale: None,
            max_seg_size: Some(512),
            sack_permitted: false,
            sack_ranges: [None; 3],
            timestamp: None,
            payload: &[],
        })]);
        assert_eq!(
            stack.turn(T0, 8),
            Ok(Turn {
                rx_received: 1,
                rx_processed: 1,
                tx_accepted: 1,
                ..IDLE
            })
        );
        assert_eq!(stack.tcp(handle).state(), State::Established);
        let sent = fixture.take_tx();
        assert_eq!(sent.len(), 1);
        let ack = segment(&sent[0]);
        assert_eq!(
            (ack.control, ack.seq_number, ack.ack_number, ack.payload.len()),
            (TcpControl::None, isn + 1, Some(peer_isn + 1), 0)
        );
        (isn, peer_isn, syn.timestamp)
    }

    fn exhaust_and_reallocate_rx_pool(fixture: &RingPort) {
        use switch_dpdk_sys::{dpdk_raw_pktmbuf_alloc, dpdk_raw_pktmbuf_free};

        let tx = fixture.in_use().1;
        assert_eq!(fixture.in_use(), (0, tx));
        let count = fixture.config().rx_pool.count as usize;
        let pool = fixture.rx_pool();
        for _ in 0..2 {
            let mut packets = Vec::new();
            loop {
                let packet = unsafe { dpdk_raw_pktmbuf_alloc(pool) };
                if packet.is_null() {
                    break;
                }
                packets.push(packet);
            }
            assert_eq!(packets.len(), count);
            assert_eq!(fixture.in_use(), (count as u32, tx));
            for packet in packets {
                unsafe { dpdk_raw_pktmbuf_free(packet) };
            }
            assert_eq!(fixture.in_use(), (0, tx));
        }
    }

    fn peer_data(isn: TcpSeqNumber, peer_seq: TcpSeqNumber, payload: &[u8]) -> Vec<u8> {
        from_peer(&TcpRepr {
            src_port: REMOTE_PORT,
            dst_port: LOCAL_PORT,
            control: TcpControl::None,
            seq_number: peer_seq,
            ack_number: Some(isn + 1),
            window_len: 65535,
            window_scale: None,
            max_seg_size: None,
            sack_permitted: false,
            sack_ranges: [None; 3],
            timestamp: None,
            payload,
        })
    }

    #[switch_test_support::pinned_test]
    fn reordered_segments_held_then_released_after_fill() {
        with_eal(|eal| {
            let fixture = RingPort::new("rxreorder", 16, 16);
            let mut stack = stack(fixture.open(eal), 1, 4);
            let handle = stack.add_tcp(tcp_socket()).unwrap();
            stack.tcp_mut(&handle).set_ack_delay(None);
            stack.connect(&handle, remote(), LOCAL_PORT).unwrap();
            let (isn, peer_isn, _) = handshake(&fixture, &mut stack, &handle);
            assert_eq!(fixture.in_use(), (0, 0));
            for (index, (offset, payload)) in [(4, b"def"), (7, b"ghi"), (1, b"abc")]
                .into_iter()
                .enumerate()
            {
                fixture.inject(&[peer_data(isn, peer_isn + offset, payload)]);
                let turn = stack.turn(T0 + Duration::from_millis(1), 8).unwrap();
                assert_eq!((turn.rx_received, turn.rx_processed), (1, 1));
                let replies = fixture.take_tx();
                assert_eq!(replies.len(), 1);
                let filled = index == 2;
                assert_eq!(
                    segment(&replies[0]).ack_number,
                    Some(peer_isn + if filled { 10 } else { 1 })
                );
                assert_eq!(stack.tcp(&handle).recv_queue(), if filled { 9 } else { 0 });
                assert_eq!(fixture.in_use(), (index as u32 + 1, 0));
            }
            let mut frames = Vec::new();
            while let Some(frame) = stack.tcp_mut(&handle).recv().unwrap() {
                frames.push(frame);
            }
            assert_eq!(frames.len(), 3);
            assert_eq!(frames.iter().map(|frame| frame.payload()).collect::<Vec<_>>(),
                vec![&b"abc"[..], &b"def"[..], &b"ghi"[..]]);
            assert_eq!(fixture.in_use(), (3, 0));
            let bytes: Vec<_> = frames.iter().flat_map(|frame| frame.payload().iter().copied()).collect();
            assert_eq!(bytes.len(), 9);
            assert_eq!(bytes.as_slice(), b"abcdefghi");
            drop(frames);
            assert_eq!(fixture.in_use(), (0, 0));
            exhaust_and_reallocate_rx_pool(&fixture);
            finish(fixture, stack);
        });
    }

    /// Established socket that has received `PING` at `T0 + 1 ms` with `receive` (no egress yet).
    /// `ack_delay` is the socket's setting; the default is 10 ms.
    fn received_ping(
        eal: &dpdk_smoltcp::Eal,
        name: &str,
        ack_delay: Option<Duration>,
    ) -> (RingPort, Stack, TcpHandle, TcpSeqNumber) {
        let fixture = RingPort::new(name, 16, 16);
        let mut stack = stack(fixture.open(eal), 1, 4);
        let handle = stack.add_tcp(tcp_socket()).unwrap();
        stack.tcp_mut(&handle).set_ack_delay(ack_delay);
        stack.connect(&handle, remote(), LOCAL_PORT).unwrap();
        let (isn, peer_isn, _) = handshake(&fixture, &mut stack, &handle);

        // Nothing received yet: nothing owed.
        stack.tcp_mut(&handle).ack_now();
        stack.send().unwrap();
        assert!(fixture.take_tx().is_empty());

        fixture.inject(&[peer_data(isn, peer_isn + 1, &PING)]);
        let turn = stack.receive(T0 + Duration::from_millis(1), 8).unwrap();
        assert_eq!((turn.rx_received, turn.rx_processed), (1, 1));
        assert!(fixture.take_tx().is_empty());
        (fixture, stack, handle, peer_isn + 1 + PING.len())
    }

    const PING: [u8; 100] = [7; 100];

    fn assert_pure_ack(frame: &[u8], ack: TcpSeqNumber) {
        let seg = segment(frame);
        assert_eq!(
            (seg.control, seg.ack_number, seg.payload.len()),
            (TcpControl::None, Some(ack), 0)
        );
    }

    fn ack_now_sends_nothing(fixture: &RingPort, stack: &mut Stack, handle: &TcpHandle) {
        stack.tcp_mut(handle).ack_now();
        stack.send().unwrap();
        assert!(fixture.take_tx().is_empty());
    }

    fn read_ping_and_finish(fixture: RingPort, mut stack: Stack, handle: TcpHandle) {
        let frame = stack.tcp_mut(&handle).recv().unwrap().unwrap();
        assert_eq!(frame.payload(), &PING[..]);
        drop(frame);
        finish(fixture, stack);
    }

    #[switch_test_support::pinned_test]
    fn ack_now_sends_owed_ack_once() {
        with_eal(|eal| {
            let (fixture, mut stack, handle, acked) =
                received_ping(eal, "acknow", Some(Duration::from_millis(10)));
            // Delayed: the 10 ms timer holds the ACK.
            stack.send().unwrap();
            assert!(fixture.take_tx().is_empty());
            stack.tcp_mut(&handle).ack_now();
            stack.send().unwrap();
            let sent = fixture.take_tx();
            assert_eq!(sent.len(), 1);
            assert_pure_ack(&sent[0], acked);
            ack_now_sends_nothing(&fixture, &mut stack, &handle);
            // The cancelled delayed-ACK timer does not fire later.
            stack.turn(T0 + Duration::from_millis(20), 8).unwrap();
            assert!(fixture.take_tx().is_empty());
            read_ping_and_finish(fixture, stack, handle);
        });
    }

    #[switch_test_support::pinned_test]
    fn poll_at_past_deadline_normalized_to_last_now() {
        with_eal(|eal| {
            let fixture = RingPort::new("pollat", 16, 16);
            let mut stack = stack(fixture.open(eal), 1, 4);
            assert_eq!(stack.poll_at(), None);
            let handle = stack.add_tcp(tcp_socket()).unwrap();
            stack.connect(&handle, remote(), LOCAL_PORT).unwrap();
            // smoltcp reports "now" as Instant 0, long before T0.
            assert_eq!(stack.poll_at(), Some(T0));

            // A future deadline's bucket is reported after the latest turn time.
            let later = T0 + Duration::from_secs(2);
            assert_eq!(
                stack.turn(later, 8),
                Ok(Turn {
                    tx_accepted: 1,
                    ..IDLE
                })
            );
            assert_eq!(fixture.take_tx(), [who_has_peer()]);
            assert!(
                matches!(stack.poll_at(), Some(p) if p > later && p <= ceil_ms(later + Duration::from_secs(1)))
            );
            finish(fixture, stack);
        });
    }
}

mod split_turn {
    // `Stack::receive` and `Stack::send`, the two halves of a turn: an
    // application that reads and writes sockets between them replies in the
    // loop iteration that received the request.

    use switch_test_kit::pair::drain_bytes;
    use dpdk_smoltcp::TcpHandle;
    use dpdk_smoltcp::smoltcp::time::{Duration, Instant};
    
    use dpdk_smoltcp::{Eal, Sent, Stack, Turn};

    use switch_test_kit::{pair, wire, with_eal};
    use pair::{config, establish, segment, Pair, Side, T0};
    use wire::Link;

    const BUDGET: usize = 32;

    const IDLE: Turn = Turn {
        rx_received: 0,
        rx_rejected: 0,
        rx_processed: 0,
        rx_staged: 0,
        tx_accepted: 0,
        tx_pending: 0,
    };

    const SENT_ONE: Sent = Sent {
        tx_accepted: 1,
        tx_pending: 0,
    };

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Mode {
        Turn,
        Split,
    }

    fn ms(millis: u64) -> Duration {
        Duration::from_millis(millis)
    }

    /// `receive` then `send` counted as one turn.
    fn combined(received: Turn, sent: Sent) -> Turn {
        Turn {
            tx_accepted: received.tx_accepted + sent.tx_accepted,
            tx_pending: sent.tx_pending,
            ..received
        }
    }

    fn new_pair(eal: &Eal, names: [&str; 2]) -> Pair {
        Pair::new(eal, names, [config(Side::A), config(Side::B)], T0)
    }

    /// Every frame on `link`'s sender ring, delivered to its receiver.
    fn forward(link: &mut Link) -> Vec<Vec<u8>> {
        let mut frames = Vec::new();
        link.forward_with(|frame| frames.push(frame.to_vec()));
        frames
    }

    /// Payloads of TCP segments `src` sent.
    fn payloads(frames: &[Vec<u8>], src: Side) -> Vec<Vec<u8>> {
        frames.iter().map(|frame| segment(frame, src).payload.to_vec()).collect()
    }

    /// A writes `data` and turns at `now`: one segment on A's TX ring.
    fn a_sends(pair: &mut Pair, a: &TcpHandle, now: Instant, data: &[u8]) {
        assert_eq!(pair.a.tcp_mut(a).send_slice(data), Ok(data.len()));
        assert_eq!(pair.a.turn(now, BUDGET).unwrap().tx_accepted, 1);
    }

    /// Read exactly `request`, then write `reply`.
    fn answer(stack: &mut Stack, handle: &TcpHandle, request: &[u8], reply: &[u8]) {
        let socket = stack.tcp_mut(handle);
        let buffer = drain_bytes(socket).unwrap();
        let read = buffer.len();
        assert_eq!(&buffer[..read], request);
        assert_eq!(socket.send_slice(reply), Ok(reply.len()));
    }

    /// Write back everything received.
    fn echo(stack: &mut Stack, handle: &TcpHandle) {
        let socket = stack.tcp_mut(handle);
        let buffer = drain_bytes(socket).unwrap();
        let read = buffer.len();
        assert_eq!(socket.send_slice(&buffer[..read]), Ok(read));
    }

    #[switch_test_support::pinned_test]
    fn reply_written_between_receive_and_send_leaves_in_send() {
        with_eal(|eal| {
            let mut pair = new_pair(eal, ["rpla", "rplb"]);
            let ([a, b], _) = establish(&mut pair, Side::A);
            let now = pair.now();

            a_sends(&mut pair, &a, now, b"req1");
            assert_eq!(pair.a_to_b.forward(), 1);
            // In-order data: the ACK is delayed, nothing leaves in receive.
            assert_eq!(
                pair.b.receive(now, BUDGET),
                Ok(Turn {
                    rx_received: 1,
                    rx_processed: 1,
                    ..IDLE
                })
            );
            answer(&mut pair.b, &b, b"req1", b"rep1");
            assert_eq!(pair.b.send(), Ok(SENT_ONE));
            assert_eq!(payloads(&forward(&mut pair.b_to_a), Side::B), [b"rep1"]);
            assert_eq!(pair.a.turn(now, BUDGET).unwrap().rx_processed, 1);

            // With turn the reply written after it waits for the next turn.
            a_sends(&mut pair, &a, now, b"req2");
            assert_eq!(pair.a_to_b.forward(), 1);
            assert_eq!(
                pair.b.turn(now, BUDGET),
                Ok(Turn {
                    rx_received: 1,
                    rx_processed: 1,
                    ..IDLE
                })
            );
            answer(&mut pair.b, &b, b"req2", b"rep2");
            assert!(forward(&mut pair.b_to_a).is_empty());
            assert_eq!(
                pair.b.turn(now, BUDGET),
                Ok(Turn {
                    tx_accepted: 1,
                    ..IDLE
                })
            );
            assert_eq!(payloads(&forward(&mut pair.b_to_a), Side::B), [b"rep2"]);
            assert_eq!(pair.a.turn(now, BUDGET).unwrap().rx_processed, 1);
            assert_eq!(pair.close(), 0);
        });
    }

    /// B's step and the frames it put on its ring, per step; A's frames.
    type Trace = (Vec<(Turn, Vec<Vec<u8>>)>, Vec<Vec<u8>>);

    /// Three rounds, 20 ms apart: A sends three 2-byte segments; B steps three
    /// times with ingress budget 2, echoing what it read after each step. In-order
    /// data makes smoltcp queue nothing during ingress.
    fn echo_rounds(pair: &mut Pair, mode: Mode) -> Trace {
        let ([a, b], _) = establish(pair, Side::A);
        let start = pair.now();
        let (mut steps, mut from_a) = (Vec::new(), Vec::new());
        for round in 0..3u8 {
            let now = start + ms(20 * u64::from(round));
            for i in 0..3 {
                a_sends(pair, &a, now, &[round, i]);
            }
            from_a.extend(forward(&mut pair.a_to_b));
            for _ in 0..3 {
                let turn = match mode {
                    Mode::Turn => pair.b.turn(now, 2).unwrap(),
                    Mode::Split => {
                        let received = pair.b.receive(now, 2).unwrap();
                        assert_eq!((received.tx_accepted, received.tx_pending), (0, 0));
                        combined(received, pair.b.send().unwrap())
                    }
                };
                steps.push((turn, forward(&mut pair.b_to_a)));
                echo(&mut pair.b, &b);
            }
            assert_eq!(pair.a.turn(now, BUDGET).unwrap().rx_processed, 2);
        }
        (steps, from_a)
    }

    #[switch_test_support::pinned_test]
    fn turn_matches_receive_then_send() {
        with_eal(|eal| {
            let [turned, split] = [(Mode::Turn, ["mtta", "mttb"]), (Mode::Split, ["mtsa", "mtsb"])]
                .map(|(mode, names)| {
                    let mut pair = new_pair(eal, names);
                    let trace = echo_rounds(&mut pair, mode);
                    assert_eq!(pair.close(), 0);
                    trace
                });
            assert_eq!(turned, split);

            let (steps, from_a) = turned;
            assert_eq!(from_a.len(), 9);
            let expected = [
                Turn {
                    rx_received: 3,
                    rx_processed: 2,
                    rx_staged: 1,
                    ..IDLE
                },
                Turn {
                    rx_processed: 1,
                    tx_accepted: 1,
                    ..IDLE
                },
                Turn {
                    tx_accepted: 1,
                    ..IDLE
                },
            ];
            for (round, steps) in steps.chunks(3).enumerate() {
                let round = round as u8;
                let turns: Vec<Turn> = steps.iter().map(|(turn, _)| *turn).collect();
                assert_eq!(turns, expected, "round {round}");
                let echoed: Vec<Vec<Vec<u8>>> =
                    steps.iter().map(|(_, frames)| payloads(frames, Side::B)).collect();
                assert_eq!(
                    echoed,
                    [vec![], vec![vec![round, 0, round, 1]], vec![vec![round, 2]]],
                    "round {round}"
                );
            }
        });
    }

}

mod explicit_flush {
    // Pending frames survive refused flushes and keep their order.

    use switch_test_kit::pair::drain_bytes;
    use dpdk_smoltcp::smoltcp::wire::{
        TcpControl, TCP_HEADER_LEN,
    };
    use dpdk_smoltcp::{frame_reserve, rx_reserve};
    use dpdk_smoltcp::{Eal, Sent, StackConfig, Turn, UdpConfig};

    use switch_test_kit::{pair, wire, with_eal};
    use pair::{config, establish, pool_count, segment, windows, Dir, Pair, Side, T0};
    use wire::Link;

    const BUDGET: usize = 32;
    const MTU: u16 = 256;

    const IDLE: Turn = Turn {
        rx_received: 0,
        rx_rejected: 0,
        rx_processed: 0,
        rx_staged: 0,
        tx_accepted: 0,
        tx_pending: 0,
    };

    fn new_pair(eal: &Eal, names: [&str; 2], pending: usize) -> Pair {
        let configs = [Side::A, Side::B].map(|side| StackConfig {
            max_udp_sockets: 1,
            tx_pending: pending,
            ..config(side)
        });
        Pair::with_ports(eal, names, configs, T0, 16, |side, port| {
            port.mtu = MTU;
            let full = windows(port.mtu, std::iter::repeat_n(4096, configs[side.index()].max_sockets));
            let reserve =
                rx_reserve(port.rx_descriptors, port.rx_burst, configs[side.index()].rx_staging, port.rx_pool.cache_size);
            // Every window full at once, plus one UDP datagram.
            port.rx_pool.count = pool_count(reserve, full + 1);
            port.frame_pool.count =
                pool_count(frame_reserve(port.tx_descriptors, configs[side.index()].tx_pending), full);
        })
    }

    fn fill_tx_ring(pair: &mut Pair) {
        let udp = pair.a
            .add_udp(UdpConfig {
                port: 5000,
                local_addr: None,
                rx_queue: 1,
                tx_checksum: false,
                broadcast: false,
            })
            .unwrap();
        for _ in 0..15 {
            pair.a
                .udp_send(&udp, Some((Side::B.ip(), 5000).into()), b"ring")
                .unwrap();
            assert_eq!(pair.a.flush(), Ok(Sent { tx_accepted: 1, tx_pending: 0 }));
        }
        pair.a.remove_udp(udp);
    }

    fn forward(link: &mut Link) -> Vec<Vec<u8>> {
        let mut frames = Vec::new();
        link.forward_with(|frame| frames.push(frame.to_vec()));
        frames
    }

    fn payloads(frames: &[Vec<u8>], src: Side) -> Vec<Vec<u8>> {
        frames
            .iter()
            .map(|frame| segment(frame, src).payload.to_vec())
            .collect()
    }

    // The SYN-ACK advertises the peer MSS; the final ACK has the negotiated
    // option size that reduces the payload in each full data segment.
    fn data_mss(handshake: &[(Dir, Vec<u8>)]) -> usize {
        let syn_ack = handshake
            .iter()
            .rev()
            .filter(|(dir, _)| *dir == Dir::BToA)
            .map(|(_, frame)| segment(frame, Side::B))
            .find(|tcp| tcp.max_seg_size.is_some())
            .expect("B sent a SYN-ACK");
        let ack = handshake
            .iter()
            .rev()
            .filter(|(dir, _)| *dir == Dir::AToB)
            .map(|(_, frame)| segment(frame, Side::A))
            .find(|tcp| tcp.max_seg_size.is_none())
            .expect("A sent the final ACK");
        assert!(ack.payload.is_empty());
        assert_eq!(ack.control, TcpControl::None);
        assert!(ack.ack_number.is_some());
        assert_eq!(syn_ack.max_seg_size, Some(MTU - 40));
        assert_eq!(syn_ack.window_len, 4096);
        let options = ack
            .header_len()
            .checked_sub(TCP_HEADER_LEN)
            .expect("TCP header");
        usize::from(syn_ack.max_seg_size.unwrap())
            .checked_sub(options)
            .expect("MSS includes room for TCP options")
    }

    fn assert_segments(frames: &[Vec<u8>], src: Side, data: &[u8], mss: usize) {
        let expected: Vec<_> = data.chunks(mss).map(<[u8]>::to_vec).collect();
        assert_eq!(payloads(frames, src), expected);
        let mut next = segment(&frames[0], src).seq_number;
        for frame in frames {
            let tcp = segment(frame, src);
            assert_eq!(tcp.seq_number, next);
            next += tcp.payload.len();
        }
    }

    #[switch_test_support::pinned_test]
    fn send_backpressure_resumes_same_socket() {
        with_eal(|eal| {
            let mut pair = new_pair(eal, ["eq3a", "eq3b"], 2);
            let ([a, b], handshake) = establish(&mut pair, Side::A);
            let mss = data_mss(&handshake);
            let data = pair::pattern(5 * mss, 3);
            fill_tx_ring(&mut pair);
            assert_eq!(pair.a.tcp_mut(&a).send_slice(&data), Ok(data.len()));
            assert_eq!(pair.a.send(), Ok(Sent { tx_accepted: 0, tx_pending: 2 }));
            assert_eq!(pair.a.send(), Ok(Sent { tx_accepted: 0, tx_pending: 2 }));
            let now = pair.now();
            assert_eq!(pair.a.poll_at(), Some(now));
            assert_eq!(pair.drain_tx(Side::A, |_| {}), 15);
            // Data leaves in frame-pool frames: the TX pool holds none of it, and
            // the socket holds all five frames until B acknowledges them.
            assert_eq!((pair.in_use()[0].1, pair.frame_in_use()[0]), (0, 5));
            assert_eq!(pair.a.send(), Ok(Sent { tx_accepted: 2, tx_pending: 0 }));
            assert_eq!(pair.a.poll_at(), Some(now));
            assert_eq!(pair.a.send(), Ok(Sent { tx_accepted: 2, tx_pending: 0 }));
            assert_eq!(pair.a.poll_at(), Some(now));
            assert_eq!(pair.a.send(), Ok(Sent { tx_accepted: 1, tx_pending: 0 }));
            assert_eq!((pair.in_use()[0].1, pair.frame_in_use()[0]), (0, 5));
            let frames = forward(&mut pair.a_to_b);
            assert_segments(&frames, Side::A, &data, mss);
            assert_eq!((pair.in_use()[0].1, pair.frame_in_use()[0]), (0, 5));
            assert_eq!(pair.b.receive(now, BUDGET).unwrap().rx_processed, 5);
            let received = drain_bytes(pair.b.tcp_mut(&b)).unwrap();
            assert_eq!(received.len(), data.len());
            assert_eq!(received, data);
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn full_pending_still_receives_data() {
        with_eal(|eal| {
            let mut pair = new_pair(eal, ["eq4a", "eq4b"], 2);
            let ([a, b], handshake) = establish(&mut pair, Side::A);
            let mss = data_mss(&handshake);
            fill_tx_ring(&mut pair);
            let data = pair::pattern(2 * mss, 4);
            assert_eq!(pair.a.tcp_mut(&a).send_slice(&data), Ok(data.len()));
            assert_eq!(pair.a.send(), Ok(Sent { tx_accepted: 0, tx_pending: 2 }));
            assert_eq!(pair.b.tcp_mut(&b).send_slice(b"request"), Ok(7));
            assert_eq!(pair.b.send().unwrap().tx_accepted, 1);
            assert_eq!(pair.b_to_a.forward(), 1);
            let now = pair.now();
            assert_eq!(
                pair.a.receive(now, BUDGET),
                Ok(Turn {
                    rx_received: 1,
                    rx_processed: 1,
                    tx_pending: 2,
                    ..IDLE
                })
            );
            assert_eq!(drain_bytes(pair.a.tcp_mut(&a)).unwrap(), b"request");
            assert_eq!(pair.in_use()[0].0, 0);
            assert_eq!(pair.drain_tx(Side::A, |_| {}), 15);
            assert_eq!(pair.a.flush(), Ok(Sent { tx_accepted: 2, tx_pending: 0 }));
            assert_eq!(pair.drain_tx(Side::A, |_| {}), 2);
            assert_eq!(pair.close(), 0);
        });
    }

    #[switch_test_support::pinned_test]
    fn into_port_returns_unflushed_frames() {
        with_eal(|eal| {
            let mut pair = new_pair(eal, ["eq5a", "eq5b"], 32);
            let ([a, _b], handshake) = establish(&mut pair, Side::A);
            let mss = data_mss(&handshake);
            let data = pair::pattern(3 * mss, 5);
            fill_tx_ring(&mut pair);
            assert_eq!(pair.a.tcp_mut(&a).send_slice(&data), Ok(data.len()));
            assert_eq!(pair.a.send(), Ok(Sent { tx_accepted: 0, tx_pending: 3 }));
            // The UDP datagrams are frame-pool copies, as are the three data
            // segments, pending and held by the socket.
            assert_eq!((pair.in_use()[0].1, pair.frame_in_use()[0]), (0, 18));
            assert_eq!(pair.drain_tx(Side::A, |_| {}), 15);
            assert_eq!((pair.in_use()[0].1, pair.frame_in_use()[0]), (0, 3));
            assert_eq!(pair.drain_tx(Side::A, |_| {}), 0);
            // close calls into_port before it checks both pools on each side are 0.
            assert_eq!(pair.close(), 0);
        });
    }

}

mod readiness {
    // Readiness tokens on a real Stack pair: which calls fire them, and that idle
    // turns, removal and dropped handles fire nothing.

    use dpdk_smoltcp::smoltcp::socket::tcp::State;
    use dpdk_smoltcp::smoltcp::time::Duration;
    use dpdk_smoltcp::smoltcp::wire::IpEndpoint;
    use dpdk_smoltcp::{frame_reserve, ReadySide, Stack, StackConfig, UdpConfig, UdpSendError};
    use switch_test_kit::pair::{self, establish_sized, Pair, Side, BUDGET, MAX_ROUNDS};
    use switch_test_kit::with_eal;

    /// Socket receive window target and transmit capacity used by these tests.
    const SMALL: usize = 6 * (1500 - 52);

    fn popped(stack: &mut Stack) -> Vec<u32> {
        let mut fired: Vec<u32> = std::iter::from_fn(|| stack.pop_fired()).collect();
        fired.sort_unstable();
        fired
    }

    /// Rounds at the earliest deadline until neither Stack has one.
    fn settle(pair: &mut Pair) {
        for _ in 0..MAX_ROUNDS {
            let Some(at) = [pair.a.poll_at(), pair.b.poll_at()].into_iter().flatten().min() else {
                return;
            };
            pair.round_at(at.max(pair.now()), |_, _| {});
        }
        panic!("deadlines remain after {MAX_ROUNDS} rounds");
    }

    #[switch_test_support::pinned_test]
    fn tcp_tokens_fire_on_segments_acks_app_calls_and_time_wait_end_only() {
        with_eal(|eal| {
            let mut pair = pair::new_pair(eal, ["rdya", "rdyb"]);
            let (h, _) = establish_sized(&mut pair, Side::A, SMALL);
            let key = pair.a.tcp_ready_key(&h[0]);
            settle(&mut pair);
            assert_eq!(popped(&mut pair.a), [], "nothing was armed");

            // Idle turns fire nothing.
            pair.a.arm_tcp(key, ReadySide::Rx, 1);
            pair.a.arm_tcp(key, ReadySide::Tx, 2);
            for _ in 0..3 {
                let round = pair.round_at(pair.now() + Duration::from_millis(1), |_, _| {});
                assert!(!round.moved());
            }
            assert_eq!(popped(&mut pair.a), []);

            // A received segment fires both halves, once.
            assert_eq!(pair.b.tcp_mut(&h[1]).send_slice(b"data"), Ok(4));
            pair.round(|_, _| {});
            pair.round(|_, _| {});
            assert!(pair.a.tcp(&h[0]).can_recv());
            assert_eq!(popped(&mut pair.a), [1, 2]);

            // tcp_mut and tcp_send_frame fire at once, between turns.
            pair.a.arm_tcp(key, ReadySide::Rx, 3);
            let frame = pair.a.tcp_mut(&h[0]).recv().unwrap().unwrap();
            assert_eq!(frame.payload(), b"data");
            assert_eq!(popped(&mut pair.a), [3]);
            drop(frame);
            pair.a.arm_tcp(key, ReadySide::Tx, 4);
            let mut out = pair.a.tx_frame().unwrap();
            out.as_mut()[..1000].fill(7);
            out.truncate(1000);
            let out = out.freeze();
            assert!(pair.a.tcp_send_frame(&h[0], out).is_ok());
            assert_eq!(popped(&mut pair.a), [4]);

            // Sending the data fires nothing; the peer's ACK that frees the room does.
            pair.a.arm_tcp(key, ReadySide::Tx, 5);
            pair.round(|_, _| {});
            assert_eq!(pair.a.tcp(&h[0]).send_queue(), 1000);
            assert_eq!(popped(&mut pair.a), []);
            settle(&mut pair);
            assert_eq!(pair.a.tcp(&h[0]).send_queue(), 0);
            assert_eq!(popped(&mut pair.a), [5]);

            // TIME-WAIT ends on a timer: turns of A alone fire nothing until it does.
            pair.a.close(&h[0]);
            settle(&mut pair);
            pair.b.close(&h[1]);
            pair.round(|_, _| {});
            pair.round(|_, _| {});
            assert_eq!(pair.a.tcp(&h[0]).state(), State::TimeWait);
            assert_eq!(pair.a.turn(pair.now(), BUDGET).unwrap().rx_received, 0);
            popped(&mut pair.a);
            pair.a.arm_tcp(key, ReadySide::Rx, 6);
            pair.a.arm_tcp(key, ReadySide::Tx, 7);
            let mut now = pair.now();
            for _ in 0..MAX_ROUNDS {
                if pair.a.tcp(&h[0]).state() == State::Closed {
                    break;
                }
                assert_eq!(popped(&mut pair.a), []);
                now = pair.a.poll_at().expect("TIME-WAIT has a deadline").max(now);
                pair.a.turn(now, BUDGET).unwrap();
            }
            assert_eq!(pair.a.tcp(&h[0]).state(), State::Closed);
            assert_eq!(popped(&mut pair.a), [6, 7]);

            // disarm reports whether the token was still armed.
            pair.a.arm_tcp(key, ReadySide::Rx, 8);
            assert!(pair.a.disarm_tcp(key, ReadySide::Rx));
            assert!(!pair.a.disarm_tcp(key, ReadySide::Rx));
            pair.a.arm_tcp(key, ReadySide::Rx, 9);
            pair.a.tcp_mut(&h[0]);
            assert!(!pair.a.disarm_tcp(key, ReadySide::Rx), "fired, not yet popped");
            assert_eq!(popped(&mut pair.a), [9]);

            // A dropped handle's tokens never fire: the Stack disarms them when it
            // orphans the socket, which changes it.
            pair.a.arm_tcp(key, ReadySide::Rx, 10);
            let [ah, bh] = h;
            drop(ah);
            pair.a.turn(now, BUDGET).unwrap();
            assert_eq!(popped(&mut pair.a), []);
            drop(bh);
            pair.close();
        })
    }

    const PORT: u16 = 1234;

    fn udp_pair(eal: &dpdk_smoltcp::Eal) -> Pair {
        let configs = [Side::A, Side::B].map(|side| StackConfig { max_udp_sockets: 2, ..pair::config(side) });
        Pair::with_ports(eal, ["rdua", "rdub"], configs, pair::T0, 16, |side, port| {
            port.rx_pool.count = 255;
            port.frame_pool.count = pair::pool_count(
                frame_reserve(port.tx_descriptors, configs[side.index()].tx_pending),
                pair::windows(port.mtu, [SMALL]),
            );
        })
    }

    fn udp_config(port: u16) -> UdpConfig {
        UdpConfig { port, local_addr: None, rx_queue: 8, tx_checksum: true, broadcast: false }
    }

    #[switch_test_support::pinned_test]
    fn udp_token_fires_on_a_queued_datagram_only() {
        with_eal(|eal| {
            let mut pair = udp_pair(eal);
            let ua = pair.a.add_udp(udp_config(PORT)).unwrap();
            let key = pair.a.udp_ready_key(&ua);
            let ub = pair.b.add_udp(udp_config(PORT)).unwrap();
            let to_a = Some(IpEndpoint::new(Side::A.ip().into(), PORT));
            assert_eq!(pair.b.udp_send(&ub, to_a, b"x"), Err(UdpSendError::NeighborPending));
            for _ in 0..3 {
                pair.round(|_, _| {});
            }

            pair.a.arm_udp(key, 1);
            for _ in 0..3 {
                pair.round_at(pair.now() + Duration::from_millis(1), |_, _| {});
            }
            assert_eq!(popped(&mut pair.a), [], "idle turns fire nothing");
            pair.b.udp_send(&ub, to_a, b"one").unwrap();
            pair.round(|_, _| {});
            pair.round(|_, _| {});
            assert_eq!(pair.a.udp(&ua).rx_queued(), 1);
            assert_eq!(popped(&mut pair.a), [1]);
            drop(pair.a.udp_mut(&ua).recv());
            assert_eq!(popped(&mut pair.a), [], "receiving and releasing fire nothing");

            pair.a.arm_udp(key, 2);
            assert!(pair.a.disarm_udp(key));
            pair.a.arm_udp(key, 3);
            pair.b.udp_send(&ub, to_a, b"two").unwrap();
            pair.round(|_, _| {});
            pair.round(|_, _| {});
            assert!(!pair.a.disarm_udp(key), "fired, not yet popped");
            assert_eq!(popped(&mut pair.a), [3]);
            drop(pair.a.udp_mut(&ua).recv());

            // A dropped handle's token never fires, also for a socket that reuses its slot.
            pair.a.arm_udp(key, 4);
            drop(ua);
            pair.b.udp_send(&ub, to_a, b"gone").unwrap();
            pair.round(|_, _| {});
            pair.round(|_, _| {});
            let reused = pair.a.add_udp(udp_config(PORT)).unwrap();
            pair.b.udp_send(&ub, to_a, b"new").unwrap();
            pair.round(|_, _| {});
            pair.round(|_, _| {});
            assert_eq!(pair.a.udp(&reused).rx_queued(), 1);
            assert_eq!(popped(&mut pair.a), []);
            drop(pair.a.udp_mut(&reused).recv());
            drop((reused, ub));
            pair.close();
        })
    }

    #[switch_test_support::pinned_test]
    fn ready_keys_reject_stale_and_cross_stack_use_and_sub_ms_rto_configures_socket() {
        use std::panic::{catch_unwind, AssertUnwindSafe};

        with_eal(|eal| {
            let mut pair = udp_pair(eal);
            let ([tcp_a, tcp_b], _) = establish_sized(&mut pair, Side::A, SMALL);
            let key_a = pair.a.tcp_ready_key(&tcp_a);

            // Stack::set_min_rto / set_initial_rto configure sub-ms datacenter RTO.
            pair.a.set_min_rto(&tcp_a, Duration::from_micros(250));
            pair.a.set_initial_rto(&tcp_a, Duration::from_micros(500));
            assert_eq!(pair.a.tcp(&tcp_a).min_rto(), Duration::from_micros(250));
            assert_eq!(pair.a.tcp(&tcp_a).initial_rto(), Duration::from_micros(500));

            // Cross-stack TcpReadyKey must panic even in release builds.
            assert!(catch_unwind(AssertUnwindSafe(|| {
                pair.b.arm_tcp(key_a, ReadySide::Rx, 1);
            }))
            .is_err());

            // Stale TcpReadyKey after remove_tcp (and slot reuse) must panic.
            pair.a.remove_tcp(tcp_a);
            let _reused_tcp = pair.a.add_tcp(pair::tcp_socket_sized(SMALL)).unwrap();
            assert!(catch_unwind(AssertUnwindSafe(|| {
                pair.a.arm_tcp(key_a, ReadySide::Rx, 2);
            }))
            .is_err());
            assert!(catch_unwind(AssertUnwindSafe(|| {
                pair.a.disarm_tcp(key_a, ReadySide::Rx);
            }))
            .is_err());

            // Same for UdpReadyKey: cross-stack and stale after remove_udp + slot reuse.
            let ua = pair.a.add_udp(udp_config(PORT)).unwrap();
            let ukey_a = pair.a.udp_ready_key(&ua);
            assert!(catch_unwind(AssertUnwindSafe(|| {
                pair.b.arm_udp(ukey_a, 1);
            }))
            .is_err());
            pair.a.remove_udp(ua);
            let _reused_udp = pair.a.add_udp(udp_config(PORT)).unwrap();
            assert!(catch_unwind(AssertUnwindSafe(|| {
                pair.a.arm_udp(ukey_a, 2);
            }))
            .is_err());
            assert!(catch_unwind(AssertUnwindSafe(|| {
                pair.a.disarm_udp(ukey_a);
            }))
            .is_err());

            drop((tcp_b, _reused_tcp, _reused_udp));
            pair.close();
        });
    }
}

mod many_connections {
    // 1024 established connections on one pair of Stacks (kit `many`): streams
    // stay apart, closed connections free their slots for new ones, dropped
    // segments are retransmitted, and pool use returns to its idle level.

    use switch_test_kit::pair::drain_bytes;
    use dpdk_smoltcp::smoltcp::socket::tcp::{RecvError, State};
    

    use switch_test_kit::many::{self, assert_quiet, Conn, WAVE};
    use switch_test_kit::pair::{pattern, App, Pair, Side, T0};
    
    use switch_test_kit::with_eal;

    const CONNECTIONS: u16 = 1024;
    const BUFFER: usize = 2048;
    /// Full-size segment payload with timestamps (MSS 1460 less 12).
    const MSS: usize = 1448;

    fn new_pair(eal: &dpdk_smoltcp::Eal, names: [&str; 2]) -> Pair {
        let capacity = usize::from(CONNECTIONS);
        Pair::new(
            eal,
            names,
            [
                many::config(Side::A, capacity),
                many::config(Side::B, capacity),
            ],
            T0,
        )
    }

    /// What `from` sends on connection `id`: one segment or less, its own bytes.
    fn message(id: u16, from: Side) -> Vec<u8> {
        let len = 1 + usize::from(id) * 97 % MSS;
        pattern(len, 2 * u32::from(id) + from as u32)
    }

    /// Neither link overflowed a ring or found a pool empty.
    fn assert_no_overflow(pair: &Pair) {
        for link in [&pair.a_to_b, &pair.b_to_a] {
            assert_eq!((link.ring_full, link.pool_empty), (0, 0));
        }
    }

    /// `WAVE` connections at a time: both ends write their `message`, then each
    /// reads the other's, which must arrive whole and unchanged, until both
    /// messages are acknowledged.
    fn exchange(pair: &mut Pair, conns: &[&Conn]) {
        for wave in conns.chunks(WAVE) {
            let mut got = vec![[Vec::new(), Vec::new()]; wave.len()];
            for conn in wave {
                for (side, stack, handle) in [
                    (Side::A, &mut pair.a, &conn.client),
                    (Side::B, &mut pair.b, &conn.server),
                ] {
                    let message = message(conn.id, side);
                    assert_eq!(
                        stack.tcp_mut(handle).send_slice(&message),
                        Ok(message.len())
                    );
                }
            }
            pair.drive(
                |_, _| {},
                |a, b| {
                    let mut moved = false;
                    let mut done = true;
                    for (conn, got) in wave.iter().zip(&mut got) {
                        for (side, stack, handle) in [
                            (Side::A, &mut *a, &conn.client),
                            (Side::B, &mut *b, &conn.server),
                        ] {
                            let socket = stack.tcp_mut(handle);
                            let buffer = drain_bytes(socket).unwrap();
                            let read = buffer.len();
                            got[side.index()].extend_from_slice(&buffer[..read]);
                            moved |= read > 0;
                            done &= socket.send_queue() == 0
                                && got[side.index()].len() >= message(conn.id, side.other()).len();
                        }
                    }
                    match (done, moved) {
                        (true, _) => App::Done,
                        (false, true) => App::Moved,
                        (false, false) => App::Idle,
                    }
                },
            );
            for (conn, got) in wave.iter().zip(&got) {
                for side in [Side::A, Side::B] {
                    assert!(
                        got[side.index()] == message(conn.id, side.other()),
                        "connection {} {side:?} read other bytes",
                        conn.id
                    );
                }
            }
            assert_no_overflow(pair);
        }
    }

    /// The clients of `group` abort (RST), or close (FIN both ways, the client
    /// through TIME-WAIT); driven until both ends of every connection are Closed.
    fn end(pair: &mut Pair, group: &[Conn], abort: bool) {
        assert!(group.len() <= WAVE);
        for conn in group {
            if abort {
                pair.a.abort(&conn.client);
            } else {
                pair.a.close(&conn.client);
            }
        }
        pair.drive(
            |_, _| {},
            |a, b| {
                let mut moved = false;
                for conn in group {
                    let server = b.tcp_mut(&conn.server);
                    if server.state() == State::CloseWait {
                        assert!(matches!(server.recv(), Err(RecvError::Finished)));
                        b.close(&conn.server);
                        moved = true;
                    }
                }
                let closed = group.iter().all(|conn| {
                    a.tcp(&conn.client).state() == State::Closed
                        && b.tcp(&conn.server).state() == State::Closed
                });
                match (closed, moved) {
                    (true, _) => App::Done,
                    (false, true) => App::Moved,
                    (false, false) => App::Idle,
                }
            },
        );
        assert_no_overflow(pair);
    }

    #[switch_test_support::pinned_test]
    fn thousand_connections_close_remove_and_reuse_slots() {
        with_eal(|eal| {
            let mut pair = new_pair(eal, ["mc2a", "mc2b"]);
            let mut conns = many::open(&mut pair, 0..CONNECTIONS, BUFFER);
            assert_quiet(&mut pair, &conns);
            let idle = pair.in_use();

            // Every 64th connection ends, one wave per way of ending.
            let mut ending = Vec::new();
            let mut remaining = Vec::new();
            for (index, conn) in conns.into_iter().enumerate() {
                if index % 64 == 0 {
                    ending.push(conn);
                } else {
                    remaining.push(conn);
                }
            }
            conns = remaining;
            let (aborted, finished) = ending.split_at(WAVE);
            end(&mut pair, aborted, true);
            end(&mut pair, finished, false);
            assert_eq!(pair.in_use(), idle);
            let slots: Vec<_> = ending.iter().map(|conn| {
                (
                    (conn.client.to_string(), conn.server.to_string()),
                    (format!("{:?}", conn.client), format!("{:?}", conn.server)),
                )
            }).collect();
            for conn in ending {
                pair.a.remove_tcp(conn.client);
                pair.b.remove_tcp(conn.server);
            }
            assert_quiet(&mut pair, &conns);

            // New connections on new ports take the freed slots, lowest first.
            let reopened = many::open(
                &mut pair,
                CONNECTIONS..CONNECTIONS + slots.len() as u16,
                BUFFER,
            );
            for (new, old) in reopened.iter().zip(&slots) {
                assert_eq!(
                    (new.client.to_string(), new.server.to_string()),
                    old.0
                );
                assert_ne!(
                    (format!("{:?}", new.client), format!("{:?}", new.server)),
                    old.1
                );
            }
            conns.extend(reopened);
            assert_quiet(&mut pair, &conns);
            exchange(&mut pair, &conns.iter().collect::<Vec<_>>());
            assert_quiet(&mut pair, &conns);
            assert_eq!(pair.in_use(), idle);
            assert_eq!(pair.close(), 0);
        });
    }

}
