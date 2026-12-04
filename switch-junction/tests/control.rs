use std::net::{Ipv4Addr, SocketAddrV4};
use std::num::NonZeroU16;

use switch_junction::control::*;

const ID: SocketId = SocketId {
    slot: 0x0102_0304,
    generation: 0xa1a2_a3a4,
};
const TCP: TcpConfig = TcpConfig {
    rx_capacity: 0x0010_2030,
    tx_capacity: 0x1122_3344,
    mss_cap: NonZeroU16::new(1460),
};
const LOCAL: ListenEndpoint = ListenEndpoint {
    addr: None,
    port: 0x1234,
};
const UDP: UdpConfig = UdpConfig {
    local: LOCAL,
    rx_queue: 16,
    tx_checksum: true,
    broadcast: false,
};

fn connect() -> ClientMessage {
    ClientMessage::Op(Op::ConnectTcp {
        id: ID,
        config: TCP,
        remote: SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 443),
        local: LOCAL,
    })
}

fn welcome() -> HostMessage {
    HostMessage::Welcome(Welcome {
        version: VERSION,
        status: WelcomeStatus::Ok,
        stream: 0x0102_0304_0506_0708,
        max_record: 0x1122_3344,
        frame_capacity: 232,
        ingress: "/tmp/j".into(),
        rx: "/rx".into(),
    })
}

fn client_bytes(message: ClientMessage) -> Vec<u8> {
    let mut bytes = Vec::new();
    message.encode(&mut bytes);
    bytes
}

fn host_bytes(message: HostMessage) -> Vec<u8> {
    let mut bytes = Vec::new();
    message.encode(&mut bytes);
    bytes
}

fn client_messages() -> Vec<ClientMessage> {
    vec![
        ClientMessage::Hello { version: VERSION, max_sockets: 32 },
        connect(),
        ClientMessage::Op(Op::ListenTcp {
            id: ID,
            config: TcpConfig { mss_cap: None, ..TCP },
            local: ListenEndpoint { addr: Some(Ipv4Addr::LOCALHOST), port: 8080 },
        }),
        ClientMessage::Op(Op::BindUdp { id: ID, config: UDP }),
        ClientMessage::Op(Op::BindUdp {
            id: ID,
            config: UdpConfig {
                local: ListenEndpoint { addr: Some(Ipv4Addr::LOCALHOST), port: 9000 },
                tx_checksum: false,
                broadcast: true,
                ..UDP
            },
        }),
        ClientMessage::Op(Op::ShutdownTcp { id: ID }),
        ClientMessage::Op(Op::Close { id: ID, unread: false }),
        ClientMessage::Op(Op::Close { id: ID, unread: true }),
        ClientMessage::Op(Op::AbortTcp { id: ID }),
    ]
}

fn host_messages() -> Vec<HostMessage> {
    let mut messages = Vec::new();
    for status in [
        WelcomeStatus::Ok,
        WelcomeStatus::BadVersion,
        WelcomeStatus::SessionsFull,
        WelcomeStatus::BadMaxSockets,
        WelcomeStatus::HostResources,
    ] {
        messages.push(HostMessage::Welcome(Welcome {
            version: VERSION,
            status,
            stream: 7,
            max_record: 4096,
            frame_capacity: 232,
            ingress: "/tmp/j".into(),
            rx: "/rx".into(),
        }));
    }
    for event in [
        Event::Connected { mss: 1460 },
        Event::Bound,
        Event::PeerFin,
        Event::Delivered,
        Event::Closed { reset_by_peer: false },
        Event::Closed { reset_by_peer: true },
        Event::Freed,
        Event::Rejected(RejectCode::TcpSocketsFull),
        Event::Rejected(RejectCode::ConnectUnaddressable),
        Event::Rejected(RejectCode::UdpPortInUse),
    ] {
        messages.push(HostMessage::Event { id: ID, event });
    }
    for reason in [
        EndReason::Kicked,
        EndReason::ProtocolError,
        EndReason::HostShutdown,
        EndReason::Finished,
    ] {
        messages.push(HostMessage::End(reason));
    }
    messages
}

#[test]
fn every_client_and_host_message_roundtrips_and_handles_partial_prefixes() {
    for message in client_messages() {
        let bytes = client_bytes(message);
        assert_eq!(ClientMessage::decode(&bytes), Ok(Some((message, bytes.len()))));
        assert_eq!(ClientMessage::decode(&bytes[..bytes.len() - 1]), Ok(None));
        if let ClientMessage::Op(op) = message {
            assert_eq!(op.id(), ID);
        }
    }
    for message in host_messages() {
        let bytes = host_bytes(message.clone());
        assert_eq!(HostMessage::decode(&bytes), Ok(Some((message, bytes.len()))));
        assert_eq!(HostMessage::decode(&bytes[..bytes.len() - 1]), Ok(None));
    }
}

#[test]
fn golden_bytes() {
    let end = HostMessage::End(EndReason::Finished);
    let end_wire = [72, 0, 1, 0, 0, 0, 0, 0, 4];
    assert_eq!(host_bytes(end.clone()), end_wire);
    assert_eq!(HostMessage::decode(&end_wire), Ok(Some((end, end_wire.len()))));

    let conn = connect();
    let conn_wire = [
        2, 0, 36, 0, 0, 0, 0, 0, 0x04, 0x03, 0x02, 0x01, 0xa4, 0xa3, 0xa2, 0xa1, 0x30, 0x20, 0x10,
        0x00, 0x44, 0x33, 0x22, 0x11, 0xb4, 0x05, 0, 0, 192, 0, 2, 1, 0xbb, 0x01, 0, 0, 0, 0, 0, 0,
        0x34, 0x12, 0, 0,
    ];
    assert_eq!(client_bytes(conn), conn_wire);
    assert_eq!(ClientMessage::decode(&conn_wire), Ok(Some((conn, conn_wire.len()))));

    let wel = welcome();
    let wel_wire = [
        64, 0, 37, 0, 0, 0, 0, 0, b'J', b'N', b'C', b'T', 3, 0, 0, 0, 8, 7, 6, 5, 4, 3, 2, 1, 0x44,
        0x33, 0x22, 0x11, 232, 0, 0, 0, 6, 0, b'/', b't', b'm', b'p', b'/', b'j', 3, 0, b'/', b'r',
        b'x',
    ];
    assert_eq!(host_bytes(wel.clone()), wel_wire);
    assert_eq!(HostMessage::decode(&wel_wire), Ok(Some((wel, wel_wire.len()))));
}

#[test]
fn one_message_and_part_of_next_consumes_only_first() {
    let first = connect();
    let mut bytes = client_bytes(first);
    let consumed = bytes.len();
    let second = client_bytes(ClientMessage::Op(Op::Close { id: ID, unread: true }));
    bytes.extend_from_slice(&second[..second.len() - 1]);
    assert_eq!(ClientMessage::decode(&bytes), Ok(Some((first, consumed))));
    assert_eq!(ClientMessage::decode(&bytes[consumed..]), Ok(None));

    let first = welcome();
    let mut bytes = host_bytes(first.clone());
    let consumed = bytes.len();
    let second = host_bytes(HostMessage::End(EndReason::Kicked));
    bytes.extend_from_slice(&second[..second.len() - 1]);
    assert_eq!(HostMessage::decode(&bytes), Ok(Some((first, consumed))));
    assert_eq!(HostMessage::decode(&bytes[consumed..]), Ok(None));
}

fn raw_header(kind: u8, flags: u8, len: u16) -> [u8; HEADER_LEN] {
    let len = len.to_le_bytes();
    [kind, flags, len[0], len[1], 0, 0, 0, 0]
}

#[test]
fn malformed_headers_magic_enums_and_welcome_paths_are_rejected() {
    assert_eq!(ClientMessage::decode(&raw_header(64, 0, 8)), Err(DecodeError::UnknownKind(64)));
    assert_eq!(HostMessage::decode(&raw_header(1, 0, 8)), Err(DecodeError::UnknownKind(1)));
    assert_eq!(
        ClientMessage::decode(&raw_header(2, 0, 35)),
        Err(DecodeError::WrongLength { kind: 2, len: 35 })
    );
    assert_eq!(
        HostMessage::decode(&raw_header(64, 0, 21)),
        Err(DecodeError::WrongLength { kind: 64, len: 21 })
    );

    let mut hello = client_bytes(ClientMessage::Hello { version: VERSION, max_sockets: 32 });
    hello[8..12].copy_from_slice(&0x0102_0304u32.to_le_bytes());
    assert_eq!(ClientMessage::decode(&hello), Err(DecodeError::BadMagic(0x0102_0304)));

    let mut wel = host_bytes(welcome());
    wel[14] = 5;
    assert_eq!(HostMessage::decode(&wel), Err(DecodeError::InvalidWelcomeStatus(5)));

    let mut bad_utf8 = host_bytes(welcome());
    bad_utf8[34] = 255;
    assert!(matches!(HostMessage::decode(&bad_utf8), Err(DecodeError::InvalidUtf8(_))));

    let mut bad_len = host_bytes(welcome());
    bad_len[32..34].copy_from_slice(&7u16.to_le_bytes());
    assert_eq!(HostMessage::decode(&bad_len), Err(DecodeError::WrongLength { kind: 64, len: 37 }));
}

#[test]
fn invalid_configs_are_checked_directly_and_on_decode() {
    let invalid_tcp = TcpConfig { rx_capacity: (1 << 30) + 1, ..TCP };
    assert_eq!(invalid_tcp.check(), Err(ConfigError::TcpRxCapacityTooLarge));
    let op = Op::ConnectTcp {
        id: ID,
        config: invalid_tcp,
        remote: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
        local: LOCAL,
    };
    assert_eq!(
        ClientMessage::decode(&client_bytes(ClientMessage::Op(op))),
        Err(DecodeError::InvalidConfig(ConfigError::TcpRxCapacityTooLarge))
    );

    for (config, error) in [
        (UdpConfig { local: ListenEndpoint { port: 0, ..LOCAL }, ..UDP }, ConfigError::UdpPortZero),
        (UdpConfig { rx_queue: 0, ..UDP }, ConfigError::UdpRxQueueZero),
    ] {
        assert_eq!(config.check(), Err(error));
        let bytes = client_bytes(ClientMessage::Op(Op::BindUdp { id: ID, config }));
        assert_eq!(ClientMessage::decode(&bytes), Err(DecodeError::InvalidConfig(error)));
    }

    assert_eq!(TcpConfig { rx_capacity: 1 << 30, tx_capacity: u32::MAX, mss_cap: None }.check(), Ok(()));
    assert_eq!(UdpConfig { rx_queue: u32::MAX, ..UDP }.check(), Ok(()));
}
