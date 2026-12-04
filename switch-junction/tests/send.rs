use std::net::{Ipv4Addr, SocketAddrV4};

use switch_junction::control::SocketId;
use switch_junction::send::{SendRecord, TCP_SEND_HEADER, UDP_SEND_HEADER, decode};

#[test]
fn decode_tcp_and_udp_records_and_rejects_truncated_or_unknown() {
    let mut tcp = [0; TCP_SEND_HEADER];
    tcp[0] = 16;
    tcp[4..8].copy_from_slice(&2u32.to_le_bytes());
    tcp[8..12].copy_from_slice(&3u32.to_le_bytes());
    let id = SocketId { slot: 2, generation: 3 };
    assert_eq!(decode(&tcp), Some(SendRecord::Tcp { id, payload: b"" }));
    assert_eq!(decode(&tcp[..TCP_SEND_HEADER - 1]), None);

    let mut bad_kind = tcp;
    bad_kind[0] = 0;
    assert_eq!(decode(&bad_kind), None);

    let mut udp = [0; UDP_SEND_HEADER];
    udp[..TCP_SEND_HEADER].copy_from_slice(&tcp);
    udp[0] = 17;
    udp[16..20].copy_from_slice(&[192, 0, 2, 9]);
    udp[20..22].copy_from_slice(&0x1234u16.to_le_bytes());
    assert_eq!(
        decode(&udp),
        Some(SendRecord::Udp {
            id,
            to: SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 9), 0x1234),
            payload: b"",
        })
    );
    assert_eq!(decode(&udp[..UDP_SEND_HEADER - 1]), None);
}
