//! Lightweight IPv4 CIDR and Ethernet MAC address types so `switch-netconf` needs no `smoltcp`.

use std::fmt;
use std::net::Ipv4Addr;
use std::str::FromStr;

/// Error returned when parsing a [`MacAddr`] or [`Ipv4Cidr`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AddrParseError;

impl fmt::Display for AddrParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid network address")
    }
}

impl std::error::Error for AddrParseError {}

/// A 6-byte Ethernet MAC address.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct MacAddr(pub [u8; 6]);

impl MacAddr {
    pub const BROADCAST: Self = Self([0xff; 6]);

    pub const fn new(bytes: [u8; 6]) -> Self {
        Self(bytes)
    }

    pub const fn octets(&self) -> [u8; 6] {
        self.0
    }

    pub const fn is_broadcast(&self) -> bool {
        matches!(self.0, [0xff, 0xff, 0xff, 0xff, 0xff, 0xff])
    }

    pub const fn is_multicast(&self) -> bool {
        self.0[0] & 0x01 != 0
    }

    pub const fn is_unicast(&self) -> bool {
        !(self.is_broadcast() || self.is_multicast())
    }
}

impl fmt::Display for MacAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let [a, b, c, d, e, g] = self.0;
        write!(f, "{a:02x}:{b:02x}:{c:02x}:{d:02x}:{e:02x}:{g:02x}")
    }
}

impl FromStr for MacAddr {
    type Err = AddrParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let bytes = s.as_bytes();
        if bytes.len() != 17 {
            return Err(AddrParseError);
        }
        let sep = bytes[2];
        if sep != b':' && sep != b'-' {
            return Err(AddrParseError);
        }
        let mut out = [0u8; 6];
        for i in 0..6 {
            let offset = i * 3;
            if i > 0 && bytes[offset - 1] != sep {
                return Err(AddrParseError);
            }
            let hi = hex_nibble(bytes[offset])?;
            let lo = hex_nibble(bytes[offset + 1])?;
            out[i] = (hi << 4) | lo;
        }
        Ok(Self(out))
    }
}

fn hex_nibble(b: u8) -> Result<u8, AddrParseError> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(AddrParseError),
    }
}

/// An IPv4 address paired with a prefix length in `0..=32`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Ipv4Cidr {
    address: Ipv4Addr,
    prefix_len: u8,
}

impl Ipv4Cidr {
    /// Creates an IPv4 CIDR. Panics if `prefix_len > 32`.
    pub const fn new(address: Ipv4Addr, prefix_len: u8) -> Self {
        assert!(prefix_len <= 32, "IPv4 prefix length must be <= 32");
        Self {
            address,
            prefix_len,
        }
    }

    pub const fn address(&self) -> Ipv4Addr {
        self.address
    }

    pub const fn prefix_len(&self) -> u8 {
        self.prefix_len
    }

    const fn mask(&self) -> u32 {
        if self.prefix_len == 0 {
            0
        } else {
            !0u32 << (32 - self.prefix_len)
        }
    }

    pub const fn netmask(&self) -> Ipv4Addr {
        Ipv4Addr::from_bits(self.mask())
    }

    /// The network block (host bits cleared).
    pub const fn network(&self) -> Self {
        let bits = u32::from_be_bytes(self.address.octets()) & self.mask();
        Self {
            address: Ipv4Addr::from_bits(bits),
            prefix_len: self.prefix_len,
        }
    }

    /// The directed broadcast address, or `None` for `/31` and `/32`.
    pub const fn broadcast(&self) -> Option<Ipv4Addr> {
        if self.prefix_len >= 31 {
            return None;
        }
        let network = u32::from_be_bytes(self.address.octets()) & self.mask();
        let host_mask = !self.mask();
        Some(Ipv4Addr::from_bits(network | host_mask))
    }

    /// Whether `addr` falls within this CIDR's subnet.
    pub const fn contains_addr(&self, addr: &Ipv4Addr) -> bool {
        let mask = self.mask();
        (u32::from_be_bytes(addr.octets()) & mask)
            == (u32::from_be_bytes(self.address.octets()) & mask)
    }

    /// Inclusive `[start, end]` range of IPv4 addresses covered by this CIDR.
    pub(crate) const fn interval(&self) -> (u32, u32) {
        let start = u32::from_be_bytes(self.address.octets()) & self.mask();
        let end = start | !self.mask();
        (start, end)
    }
}

impl fmt::Display for Ipv4Cidr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.address, self.prefix_len)
    }
}

impl FromStr for Ipv4Cidr {
    type Err = AddrParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (addr, prefix) = s.split_once('/').ok_or(AddrParseError)?;
        if prefix.is_empty() || !prefix.bytes().all(|b| b.is_ascii_digit()) {
            return Err(AddrParseError);
        }
        let address: Ipv4Addr = addr.parse().map_err(|_| AddrParseError)?;
        let prefix_len: u8 = prefix.parse().map_err(|_| AddrParseError)?;
        if prefix_len > 32 {
            return Err(AddrParseError);
        }
        Ok(Self {
            address,
            prefix_len,
        })
    }
}

/// Unicast check matching smoltcp's `IpAddress::Ipv4(addr).is_unicast()`.
pub(crate) const fn is_unicast_ipv4(addr: Ipv4Addr) -> bool {
    !addr.is_broadcast() && !addr.is_multicast() && !addr.is_unspecified()
}
