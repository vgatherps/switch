use crate::phy::ChecksumCapabilities;
use crate::wire::{
    EthernetAddress, EthernetFrame, EthernetProtocol, Ipv4Address, Ipv4Packet, Ipv4Repr,
    checksum,
};
use crate::wire::{TcpControl, TcpOption, TcpPacket, TcpRepr};
use byteorder::{ByteOrder, NetworkEndian};
use crate::wire::{UdpPacket, UdpRepr};

/// Ethernet and IPv4 headers with zero total length and checksum, plus their partial sums.
#[derive(Debug)]
pub(crate) struct Ipv4Prefix {
    bytes: [u8; 34],
    changes: u64,
    src_mac: EthernetAddress,
    src: Ipv4Address,
    dst: Ipv4Address,
    hop_limit: u8,
    ip_sum: u16,
    pseudo_sum: u16,
}

impl Ipv4Prefix {
    fn new(
        src_mac: EthernetAddress,
        dst_mac: EthernetAddress,
        ip: &Ipv4Repr,
        changes: u64,
    ) -> Self {
        let mut bytes = [0; 34];
        let mut frame = EthernetFrame::new_unchecked(&mut bytes[..]);
        frame.set_src_addr(src_mac);
        frame.set_dst_addr(dst_mac);
        frame.set_ethertype(EthernetProtocol::Ipv4);
        let mut packet = Ipv4Packet::new_unchecked(frame.payload_mut());
        Ipv4Repr {
            payload_len: 0,
            ..*ip
        }
        .emit(&mut packet, &ChecksumCapabilities::ignored());
        packet.set_total_len(0);
        let ip_sum = checksum::data(&bytes[14..34]);
        Self {
            bytes,
            changes,
            src_mac,
            src: ip.src_addr,
            dst: ip.dst_addr,
            hop_limit: ip.hop_limit,
            ip_sum,
            pseudo_sum: checksum::pseudo_header_v4(&ip.src_addr, &ip.dst_addr, ip.next_header, 0),
        }
    }

    fn fits(&self, changes: u64, src_mac: EthernetAddress, ip: &Ipv4Repr) -> bool {
        self.changes == changes
            && self.src_mac == src_mac
            && self.src == ip.src_addr
            && self.dst == ip.dst_addr
            && self.hop_limit == ip.hop_limit
    }

    fn emit(&self, frame: &mut [u8], ip: &Ipv4Repr, caps: &ChecksumCapabilities) {
        frame[..34].copy_from_slice(&self.bytes);
        let total_len = 20 + ip.payload_len as u16;
        let mut packet = Ipv4Packet::new_unchecked(&mut frame[14..]);
        packet.set_total_len(total_len);
        packet.set_checksum(if caps.ipv4.tx() {
            !checksum::combine(&[self.ip_sum, total_len])
        } else {
            0
        });
    }
}

#[derive(Debug)]
pub(crate) struct TcpTemplate {
    prefix: Ipv4Prefix,
    src_port: core::num::NonZeroU16,
    dst_port: u16,
}

impl TcpTemplate {
    pub(crate) fn new(
        src_mac: EthernetAddress,
        dst_mac: EthernetAddress,
        ip: &Ipv4Repr,
        src_port: u16,
        dst_port: u16,
        changes: u64,
    ) -> Self {
        Self {
            prefix: Ipv4Prefix::new(src_mac, dst_mac, ip, changes),
            src_port: core::num::NonZeroU16::new(src_port)
                .expect("TCP template source port must be nonzero"),
            dst_port,
        }
    }

    pub(crate) fn is_eligible(tcp: &TcpRepr) -> bool {
        tcp.ack_number.is_some()
            && matches!(
                tcp.control,
                TcpControl::None | TcpControl::Psh | TcpControl::Fin | TcpControl::Rst
            )
    }

    pub(crate) fn fits(
        &self,
        changes: u64,
        src_mac: EthernetAddress,
        ip: &Ipv4Repr,
        tcp: &TcpRepr,
    ) -> bool {
        self.prefix.fits(changes, src_mac, ip)
            && self.src_port.get() == tcp.src_port
            && self.dst_port == tcp.dst_port
    }

    /// Writes the whole segment into `frame`: headers, then `tcp.payload`.
    pub(crate) fn emit(
        &self,
        frame: &mut [u8],
        ip: &Ipv4Repr,
        tcp: &TcpRepr,
        checksum: &ChecksumCapabilities,
    ) {
        assert!(
            tcp.max_seg_size.is_none() && tcp.window_scale.is_none() && !tcp.sack_permitted,
            "ACK-bearing TCP template segment carries SYN-only options"
        );
        let (headers, payload) = frame.split_at_mut(34 + tcp.header_len());
        self.emit_header(headers, ip, tcp, tcp.payload, checksum);
        payload.copy_from_slice(tcp.payload);
    }

    /// Writes the Ethernet, IPv4 and TCP headers, SACK option included, into `frame`
    /// (`34 + tcp.header_len()` long) and sums `payload` where it lies, which need not be behind
    /// the headers. The stack sends no timestamp option. The TCP header length is taken from
    /// `frame`, so a caller with a fixed 20-byte header compiles out the options.
    #[inline]
    pub(crate) fn emit_header(
        &self,
        frame: &mut [u8],
        ip: &Ipv4Repr,
        tcp: &TcpRepr,
        payload: &[u8],
        checksum: &ChecksumCapabilities,
    ) {
        debug_assert!(tcp.timestamp.is_none(), "TCP template segment carries a timestamp");
        let header_len = frame.len() - 34;
        debug_assert_eq!(header_len, tcp.header_len(), "TCP header length is not the frame's");
        self.prefix.emit(frame, ip, checksum);

        let mut packet = TcpPacket::new_unchecked(&mut frame[34..]);
        packet.set_src_port(tcp.src_port);
        packet.set_dst_port(tcp.dst_port);
        packet.set_seq_number(tcp.seq_number);
        packet.set_ack_number(tcp.ack_number.expect("TCP template requires ACK"));
        packet.set_header_len(header_len as u8);
        packet.clear_flags();
        packet.set_ack(true);
        match tcp.control {
            TcpControl::None => (),
            TcpControl::Psh => packet.set_psh(true),
            TcpControl::Fin => packet.set_fin(true),
            TcpControl::Rst => packet.set_rst(true),
            _ => unreachable!("TCP control does not fit template"),
        }
        packet.set_window_len(tcp.window_len);
        packet.set_checksum(0);
        packet.set_urgent_at(0);
        let options_sum = if header_len > 20 {
            let options = TcpOption::SackRange(tcp.sack_ranges).emit(packet.options_mut());
            if !options.is_empty() {
                TcpOption::EndOfList.emit(options);
            }
            checksum::data(&packet.as_ref()[20..header_len])
        } else {
            0
        };
        if checksum.tcp.tx() {
            let tcp_len = ip.payload_len as u16;
            // The fixed header is summed from its field values and the payload from its source, so
            // no checksum load spans the narrow header stores or reads back a copied payload.
            let seq = tcp.seq_number.0 as u32;
            let ack = tcp.ack_number.expect("TCP template requires ACK").0 as u32;
            let sum = !checksum::combine(&[
                self.prefix.pseudo_sum,
                tcp_len,
                tcp.src_port,
                tcp.dst_port,
                (seq >> 16) as u16,
                seq as u16,
                (ack >> 16) as u16,
                ack as u16,
                NetworkEndian::read_u16(&packet.as_ref()[12..14]),
                tcp.window_len,
                options_sum,
                checksum::data(payload),
            ]);
            packet.set_checksum(sum);
        }
    }
}

#[derive(Debug)]
pub(crate) struct UdpTemplate {
    prefix: Ipv4Prefix,
    src_port: u16,
    dst_port: u16,
    max_payload: u16,
}

impl UdpTemplate {
    pub(crate) fn new(
        src_mac: EthernetAddress,
        dst_mac: EthernetAddress,
        ip: &Ipv4Repr,
        src_port: u16,
        dst_port: u16,
        changes: u64,
        max_payload: u16,
    ) -> Self {
        Self {
            prefix: Ipv4Prefix::new(src_mac, dst_mac, ip, changes),
            src_port,
            dst_port,
            max_payload,
        }
    }

    #[inline(always)]
    pub(crate) fn matches_destination(
        &self,
        changes: u64,
        dst: Ipv4Address,
        dst_port: u16,
    ) -> bool {
        self.prefix.changes == changes && self.prefix.dst == dst && self.dst_port == dst_port
    }

    #[inline(always)]
    pub(crate) fn max_payload(&self) -> u16 {
        self.max_payload
    }

    pub(crate) fn fits(
        &self,
        changes: u64,
        src_mac: EthernetAddress,
        ip: &Ipv4Repr,
        udp: &UdpRepr,
    ) -> bool {
        self.prefix.fits(changes, src_mac, ip)
            && self.src_port == udp.src_port
            && self.dst_port == udp.dst_port
    }

    /// Write the 42 header bytes into `frame` (42 long) and sum `payload`, which lies behind
    /// them. The caller checked that `ip.payload_len` is the UDP length of `payload`
    /// (`Interface::udp_send_frame`). Inlined into the one publish path: as a call it costs
    /// the UDP send about 40 instructions.
    #[inline(always)]
    pub(crate) fn emit_header(
        &self,
        frame: &mut [u8],
        ip: &Ipv4Repr,
        payload: &[u8],
        checksum: &ChecksumCapabilities,
    ) {
        debug_assert_eq!(ip.payload_len, 8 + payload.len());
        self.prefix.emit(frame, ip, checksum);
        let mut packet = UdpPacket::new_unchecked(&mut frame[34..]);
        let udp_len = ip.payload_len as u16;
        packet.set_src_port(self.src_port);
        packet.set_dst_port(self.dst_port);
        packet.set_len(udp_len);
        packet.set_checksum(if checksum.udp.tx() {
            self.checksum(udp_len, payload)
        } else {
            0
        });
    }

    /// The UDP checksum field: header words from their values plus `payload`'s sum; a computed
    /// 0 is sent as 0xffff.
    #[inline]
    fn checksum(&self, udp_len: u16, payload: &[u8]) -> u16 {
        let sum = !checksum::combine(&[
            self.prefix.pseudo_sum,
            udp_len,
            self.src_port,
            self.dst_port,
            udp_len,
            checksum::data(payload),
        ]);
        if sum == 0 { 0xffff } else { sum }
    }
}
