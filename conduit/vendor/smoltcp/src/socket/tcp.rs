// Heads up! Before working on this file you should read, at least, RFC 793 and
// the parts of RFC 1122 that discuss TCP, as well as RFC 7323 for some of the TCP options.
// Consult RFC 7414 when implementing a new feature.

use core::fmt::Display;
use core::fmt;

use crate::phy::{PacketMeta, RxBuf, ImmutableFrame, TxSource, OwnedFrame};
use crate::socket::{Context, PollAt};
use crate::time::{Duration, Instant};
use crate::wire::{
    IpAddress, IpEndpoint, IpListenEndpoint, IpProtocol, IpRepr, TCP_HEADER_LEN, TcpControl,
    TcpRepr, TcpSeqNumber,
};

mod congestion;
mod rx_buffer;
#[cfg_attr(not(test), allow(dead_code))]
mod rx_store;
#[cfg_attr(not(test), allow(dead_code))]
mod tx_queue;

use congestion::cubic::Cubic;
pub(crate) use rx_buffer::RxBuffer;
pub use rx_buffer::TcpFrame;
use rx_store::Decision;
use tx_queue::{Seg, TxQueue};

/// What a TCP socket is built from. Sockets exist only inside a [`crate::iface::TcpSet`], which
/// builds them with [`crate::iface::TcpSet::add_admitted`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    /// Target advertised receive window in bytes, at most 1 GiB. Contiguous payload is accepted
    /// even past the advertised edge; out-of-order data remains window-bounded. RX frames use the
    /// shared pool, so this is not a limit on buffered or application-held data.
    pub rx_capacity: usize,
    /// Queued and unacknowledged transmit bytes.
    pub tx_capacity: usize,
    /// Cap on the advertised MSS and outgoing segment payloads, never `Some(0)`.
    pub mss_cap: Option<u16>,
}

/// Estimate TX mbufs for pool sizing, assuming full-size frames, with a minimum of six.
/// Small frames can require more mbufs; this is not an admission guarantee or socket limit.
///
/// Panics if `ip_mtu` is below IPv4's minimum of 68 bytes or `mss_cap` is `Some(0)`.
pub fn tx_mbuf_budget(config: &Config, ip_mtu: usize) -> usize {
    assert!(config.mss_cap != Some(0), "MSS cap must not be zero");
    full_frame_mbuf_estimate(config.tx_capacity, segment_payload(ip_mtu, config.mss_cap))
}

fn segment_payload(ip_mtu: usize, mss_cap: Option<u16>) -> usize {
    assert!(ip_mtu >= 68, "IP MTU must be at least 68 bytes");
    ip_mtu.checked_sub(40).expect("IP MTU is at least 68")
        .min(mss_cap.map_or(usize::MAX, usize::from))
}

fn full_frame_mbuf_estimate(tx_capacity: usize, payload: usize) -> usize {
    let whole = tx_capacity / payload;
    let rounded = whole
        .checked_add(usize::from(tx_capacity % payload != 0))
        .expect("TX mbuf budget exceeds usize");
    rounded.max(6)
}

macro_rules! tcp_trace {
    ($($arg:expr),*) => (net_log!(trace, $($arg),*));
}

/// Error returned by [`Socket::listen`]
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum ListenError {
    InvalidState,
    Unaddressable,
}

impl Display for ListenError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match *self {
            ListenError::InvalidState => write!(f, "invalid state"),
            ListenError::Unaddressable => write!(f, "unaddressable destination"),
        }
    }
}

impl core::error::Error for ListenError {}

/// Error returned by [`Socket::connect`]
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum ConnectError {
    InvalidState,
    Unaddressable,
    AddressInUse,
}

impl Display for ConnectError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match *self {
            ConnectError::InvalidState => write!(f, "invalid state"),
            ConnectError::Unaddressable => write!(f, "unaddressable destination"),
            ConnectError::AddressInUse => write!(f, "address in use"),
        }
    }
}

impl core::error::Error for ConnectError {}

/// Error returned by [`Socket::send_slice`].
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum SendError {
    InvalidState,
}

impl Display for SendError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match *self {
            SendError::InvalidState => write!(f, "invalid state"),
        }
    }
}

impl core::error::Error for SendError {}

/// Error returned by [`Socket::send_frame`].
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum SendFrameError {
    InvalidState,
    Foreign,
    Empty,
    Full,
}

impl Display for SendFrameError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match *self {
            SendFrameError::InvalidState => write!(f, "invalid state"),
            SendFrameError::Foreign => write!(f, "frame belongs to another source"),
            SendFrameError::Empty => write!(f, "frame is empty"),
            SendFrameError::Full => write!(f, "send queue is full"),
        }
    }
}

impl core::error::Error for SendFrameError {}

/// Error returned by [`Socket::recv`]
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum RecvError {
    InvalidState,
    Finished,
}

impl Display for RecvError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match *self {
            RecvError::InvalidState => write!(f, "invalid state"),
            RecvError::Finished => write!(f, "operation finished"),
        }
    }
}

impl core::error::Error for RecvError {}

/// The state of a TCP socket, according to [RFC 793].
///
/// [RFC 793]: https://tools.ietf.org/html/rfc793
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum State {
    Closed,
    Listen,
    SynSent,
    SynReceived,
    Established,
    FinWait1,
    FinWait2,
    CloseWait,
    Closing,
    LastAck,
    TimeWait,
}

impl fmt::Display for State {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match *self {
            State::Closed => write!(f, "CLOSED"),
            State::Listen => write!(f, "LISTEN"),
            State::SynSent => write!(f, "SYN-SENT"),
            State::SynReceived => write!(f, "SYN-RECEIVED"),
            State::Established => write!(f, "ESTABLISHED"),
            State::FinWait1 => write!(f, "FIN-WAIT-1"),
            State::FinWait2 => write!(f, "FIN-WAIT-2"),
            State::CloseWait => write!(f, "CLOSE-WAIT"),
            State::Closing => write!(f, "CLOSING"),
            State::LastAck => write!(f, "LAST-ACK"),
            State::TimeWait => write!(f, "TIME-WAIT"),
        }
    }
}

/// RTO before the first RTT sample.
const DEFAULT_RTO: Duration = Duration::from_millis(300);
/// Floor of the variance term of the RTO computed from samples: RTO = SRTT + max(4 · RTTVAR,
/// MIN_RTO), as Linux does. A peer's delayed ACK (ours 10 ms, Linux's up to 40 ms) adds to
/// the path RTT; on a steady path RTTVAR shrinks, and a floor on the whole RTO would leave
/// a 40 ms delay no room over a 70 ms RTT, so each delayed ACK would draw a spurious
/// retransmit.
const MIN_RTO: Duration = Duration::from_millis(50);
const MAX_RTO: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy)]
struct SmoothedRtt {
    sent_at: Instant,
    /// Smoothed RTT (SRTT) in microseconds.
    srtt: u32,
    /// RTT variation (RTTVAR) in microseconds.
    rttvar: u32,
    sent_seq: TcpSeqNumber,
    max_seq_sent: TcpSeqNumber,
    /// true if we have made at least one rtt measurement.
    have_measurement: bool,
    sampling: bool,
    max_seq_sent_valid: bool,
}

impl Default for SmoothedRtt {
    fn default() -> Self {
        Self {
            sent_at: Instant::ZERO,
            srtt: 0, // ignored, will be overwritten on first measurement.
            rttvar: 0,
            sent_seq: TcpSeqNumber(0),
            max_seq_sent: TcpSeqNumber(0),
            have_measurement: false,
            sampling: false,
            max_seq_sent_valid: false,
        }
    }
}

impl SmoothedRtt {
    #[cfg(test)]
    fn timestamp(&self) -> Option<(Instant, TcpSeqNumber)> {
        if self.sampling {
            Some((self.sent_at, self.sent_seq))
        } else {
            None
        }
    }

    /// Smoothed RTT in microseconds, or 0 before the first sample.
    fn smoothed_rtt(&self) -> u32 {
        if self.have_measurement { self.srtt } else { 0 }
    }

    /// RFC 6298 (2.1)-(2.5) RTO, before backoff, with `min_rto_us` flooring the variance term
    /// instead of the whole RTO. The clock granularity G of (2.2)/(2.3) is ignored: the clock
    /// counts microseconds.
    fn retransmission_timeout(&self, min_rto_us: u64, initial_rto_us: u64) -> Duration {
        if !self.have_measurement {
            return Duration::from_micros(initial_rto_us);
        }
        let variance = (4 * u64::from(self.rttvar)).max(min_rto_us);
        Duration::from_micros((u64::from(self.srtt) + variance).min(MAX_RTO.total_micros()))
    }

    /// Make the RTO `rto` (floored at MIN_RTO) until the next sample or reset.
    #[cfg(test)]
    fn seed(&mut self, rto: Duration) {
        let srtt = rto.total_micros().saturating_sub(MIN_RTO.total_micros());
        self.srtt = u32::try_from(srtt).expect("seeded RTO must fit in u32 micros");
        self.rttvar = 0;
        self.have_measurement = true;
    }

    /// Integer divisions round up, so the RTO never comes out below the exact formula.
    fn sample(&mut self, new_rtt: u32) {
        if self.have_measurement {
            // RFC 6298 (2.3) When a subsequent RTT measurement R' is made, a host MUST set
            // RTTVAR <- 3/4 RTTVAR + 1/4 |SRTT - R'|, then SRTT <- 7/8 SRTT + 1/8 R'.
            let delta = u64::from(self.srtt.abs_diff(new_rtt));
            self.rttvar = (3 * u64::from(self.rttvar) + delta).div_ceil(4) as u32;
            self.srtt = (7 * u64::from(self.srtt) + u64::from(new_rtt)).div_ceil(8) as u32;
        } else {
            // RFC 6298 (2.2) When the first RTT measurement R is made, the host MUST set
            // SRTT <- R, RTTVAR <- R/2.
            self.have_measurement = true;
            self.srtt = new_rtt;
            self.rttvar = new_rtt.div_ceil(2);
        }

        tcp_trace!("rtte: sample={:?} srtt={:?} rttvar={:?}", new_rtt, self.srtt, self.rttvar);
    }

    fn on_send(&mut self, timestamp: Instant, seq: TcpSeqNumber) {
        if !self.max_seq_sent_valid || seq > self.max_seq_sent {
            self.max_seq_sent = seq;
            self.max_seq_sent_valid = true;
            if !self.sampling {
                self.sent_at = timestamp;
                self.sent_seq = seq;
                self.sampling = true;
                tcp_trace!("rtte: sampling at seq={:?}", seq);
            }
        }
    }

    fn on_ack(&mut self, timestamp: Instant, seq: TcpSeqNumber) {
        if self.sampling && seq >= self.sent_seq {
            // A sample beyond u32 micros (71 minutes) only matters through the 60 s RTO cap.
            let micros = (timestamp - self.sent_at).total_micros();
            self.sample(u32::try_from(micros).unwrap_or(u32::MAX));
            self.sampling = false;
        }
    }

    fn on_retransmit(&mut self) {
        if self.sampling {
            tcp_trace!("rtte: abort sampling due to retransmit");
        }
        self.sampling = false;
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Timer {
    Idle,
    Retransmit {
        expires_at: Instant,
    },
    FastRetransmit,
    ZeroWindowProbe {
        expires_at: Instant,
        // The expiry for this pending probe already advanced backoff.
        backoff_applied: bool,
    },
    Close {
        expires_at: Instant,
    },
}

const ACK_DELAY_DEFAULT: Duration = Duration::from_millis(10);
const CLOSE_DELAY: Duration = Duration::from_millis(10_000);
const ORPHAN_FIN_WAIT_2_TIMEOUT: Duration = Duration::from_secs(60);
const ORPHAN_RETRIES: u32 = 8;
/// SYN-ACK retransmissions before a passive open is given up and the socket listens again
/// (Linux `tcp_synack_retries` default).
const SYNACK_RETRIES: u32 = 5;
/// Most frames one socket holds past its first gap; an out-of-order segment beyond them is
/// refused. Each holds one frame of the shared RX pool, so this bounds what one peer pins.
pub const MAX_OUT_OF_ORDER_VIEWS: usize = 1024;

impl Timer {
    fn new() -> Timer {
        Timer::Idle
    }

    fn should_retransmit(&self, timestamp: Instant) -> bool {
        match *self {
            Timer::Retransmit { expires_at } if timestamp >= expires_at => true,
            Timer::FastRetransmit => true,
            _ => false,
        }
    }

    fn should_close(&self, timestamp: Instant) -> bool {
        match *self {
            Timer::Close { expires_at } if timestamp >= expires_at => true,
            _ => false,
        }
    }

    fn should_zero_window_probe(&self, timestamp: Instant) -> bool {
        match *self {
            Timer::ZeroWindowProbe { expires_at, .. } if timestamp >= expires_at => true,
            _ => false,
        }
    }

    fn poll_at(&self) -> PollAt {
        match *self {
            Timer::Idle => PollAt::Ingress,
            Timer::ZeroWindowProbe { expires_at, .. } => PollAt::Time(expires_at),
            Timer::Retransmit { expires_at, .. } => PollAt::Time(expires_at),
            Timer::FastRetransmit => PollAt::Now,
            Timer::Close { expires_at } => PollAt::Time(expires_at),
        }
    }

    fn set_for_idle(&mut self) {
        *self = Timer::Idle
    }

    fn set_for_retransmit(&mut self, timestamp: Instant, delay: Duration) {
        match *self {
            Timer::Idle
            | Timer::FastRetransmit
            | Timer::Retransmit { .. }
            | Timer::ZeroWindowProbe { .. } => {
                *self = Timer::Retransmit {
                    expires_at: timestamp + delay,
                }
            }
            Timer::Close { .. } => (),
        }
    }

    fn set_for_fast_retransmit(&mut self) {
        *self = Timer::FastRetransmit
    }

    fn set_for_close(&mut self, timestamp: Instant) {
        *self = Timer::Close {
            expires_at: timestamp + CLOSE_DELAY,
        }
    }

    fn set_for_orphan_fin_wait_2(&mut self, timestamp: Instant) {
        *self = Timer::Close {
            expires_at: timestamp + ORPHAN_FIN_WAIT_2_TIMEOUT,
        }
    }

    fn set_for_zero_window_probe(&mut self, timestamp: Instant, delay: Duration) {
        *self = Timer::ZeroWindowProbe {
            expires_at: timestamp + delay,
            backoff_applied: false,
        }
    }

    fn is_idle(&self) -> bool {
        matches!(self, Timer::Idle)
    }

    fn is_zero_window_probe(&self) -> bool {
        matches!(self, Timer::ZeroWindowProbe { .. })
    }

    fn is_retransmit(&self) -> bool {
        matches!(self, Timer::Retransmit { .. } | Timer::FastRetransmit)
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
enum AckDelayTimer {
    Idle,
    Waiting(Instant),
    Immediate,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
#[repr(u8)]
enum AckKind {
    Idle,
    Waiting,
    Immediate,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
struct Tuple {
    local: IpEndpoint,
    remote: IpEndpoint,
}

/// RFC 6528: a keyed tuple hash plus the interface clock in 4 microsecond ticks.
fn initial_seq_no(secret: [u64; 2], tuple: Tuple, now: Instant) -> TcpSeqNumber {
    use core::hash::Hasher;

    #[allow(deprecated)]
    let mut hash = core::hash::SipHasher::new_with_keys(secret[0], secret[1]);
    for endpoint in [tuple.local, tuple.remote] {
        match endpoint.addr {
            IpAddress::Ipv4(addr) => hash.write(&addr.octets()),
        }
        hash.write(&endpoint.port.to_be_bytes());
    }
    let clock = (now.total_micros() / 4) as u32;
    TcpSeqNumber((hash.finish() as u32).wrapping_add(clock) as i32)
}

impl Display for Tuple {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.local, self.remote)
    }
}

#[derive(Debug)]
pub(crate) struct PendingRxCommit {
    kept: core::ops::Range<usize>,
    payload_start: usize,
    payload_len: usize,
}

/// A Transmission Control Protocol socket.
///
/// A TCP socket may passively listen for connections or actively connect to another endpoint.
/// Note that, for listening sockets, there is no "backlog"; to be able to simultaneously
/// accept several connections, as many sockets must be allocated, or any new connection
/// attempts will be reset.
#[derive(Debug)]
#[repr(C)]
pub struct Socket<'a> {
    /// The IPv4 time-to-live value used in outgoing packets.
    hop_limit: Option<core::num::NonZeroU8>,
    /// The number of packets received directly after
    /// each other which have the same ACK number.
    local_rx_dup_acks: u8,
    ack_delay_enabled: bool,
    rx_fin_received: bool,
    in_rto_loss_episode: bool,
    /// Whether or not the remote supports selective ACK as described in RFC 2018.
    remote_has_sack: bool,
    timer: Timer,
    /// Delayed ack timer. If set, packets containing exclusively
    /// ACK or window updates (ie, no data) won't be sent until expiry.
    ack_at: Instant,
    /// The sequence number corresponding to the beginning of the transmit buffer.
    /// I.e. an ACK(local_seq_no+n) packet removes n bytes from the transmit buffer.
    local_seq_no: TcpSeqNumber,
    /// The sequence number corresponding to the beginning of the receive buffer.
    /// I.e. userspace reading n bytes adds n to remote_seq_no.
    remote_seq_no: TcpSeqNumber,
    /// The next sequence number to send from the transmit buffer: the end of the
    /// last segment sent, rewound to local_seq_no by a retransmission timeout.
    /// I.e. in an idle socket, local_seq_no+tx_queue.len().
    remote_last_seq: TcpSeqNumber,
    /// The highest sequence number sent: the end of the furthest segment sent,
    /// zero window probe byte included. A retransmission timeout leaves it.
    remote_max_seq: TcpSeqNumber,
    /// The last acknowledgement number sent.
    /// I.e. in an idle socket, remote_seq_no+rx_buffer.len().
    remote_last_ack: Option<TcpSeqNumber>,
    /// The last advertised receive window in bytes, including unscaled SYN windows.
    remote_last_win_bytes: u32,
    /// The remote window size, relative to local_seq_no
    /// I.e. we're allowed to send octets until local_seq_no+remote_win_len
    remote_win_len: u32,
    state: State,
    ack_kind: AckKind,
    /// The sending window scaling factor advertised to remotes which support RFC 1323.
    /// It is zero if the window <= 64KiB and/or the remote does not support it.
    remote_win_shift: u8,
    /// If a fast retransmit needs to occur
    pending_fast_retransmit: bool,
    /// Whether remote_last_ack is a peer SYN marker rather than a sent ACK.
    remote_last_ack_is_marker: bool,
    local_rx_last_seq_valid: bool,
    local_rx_last_ack_valid: bool,
    recover_valid: bool,
    /// Current 4-tuple (local and remote endpoints).
    tuple: Option<Tuple>,
    /// The receive window scaling factor for remotes which support RFC 1323, None if unsupported.
    remote_win_scale: Option<u8>,
    /// The maximum number of data octets that the remote side may receive.
    remote_mss: u16,
    connection_mss_cap: Option<core::num::NonZeroU16>,
    /// Largest accepted send window, after scaling.
    max_snd_wnd: u32,
    /// Sequence number of the segment that last updated the send window (SND.WL1).
    remote_win_seq: TcpSeqNumber,
    rx_fin_seq: Option<TcpSeqNumber>,
    /// The sequence number of the last packet received, used for sACK
    local_rx_last_seq: TcpSeqNumber,
    /// The ACK number of the last packet received.
    local_rx_last_ack: TcpSeqNumber,
    recover: TcpSeqNumber,
    rto_backoff: u32,
    tx_queue: TxQueue,
    tx_seg_bytes: u32,
    lifetime: core::marker::PhantomData<&'a mut [u8]>,
    rtte: SmoothedRtt,
    /// The congestion control algorithm.
    congestion_controller: Cubic,
    rx_buffer: RxBuffer,
    /// Duration for Delayed ACK in microseconds.
    ack_delay_us: u64,
    /// Minimum RTO variance floor in microseconds (survives reset/reconnect).
    min_rto_us: u64,
    /// Initial RTO before the first RTT sample in microseconds (survives reset/reconnect).
    initial_rto_us: u64,
    retransmits: u64,
    loss_events: u64,
    initial_window: usize,
    /// Address passed to listen(). Listen address is set when listen() is called and
    /// used every time the socket is reset back to the LISTEN state.
    listen_endpoint: IpListenEndpoint,
    /// Acknowledged sequence space, excluding a passive-open SYN.
    bytes_acked: u64,
    /// Receive MSS estimate (Linux icsk_ack.rcv_mss): grows from full in-order payloads,
    /// capped at our advertised MSS. Initialized from the send MSS and receive window,
    /// clamped to 88..=536. More unacknowledged bytes while the delayed-ACK timer runs
    /// sends the ACK at once.
    rcv_mss: usize,
    /// Next permitted challenge ACK or duplicate-SYN SYN-ACK resend (500 ms per socket).
    challenge_ack_timer: Instant,
    pub(crate) rx_refused_segments: u32,
    mss_cap: Option<core::num::NonZeroU16>,
    orphaned: bool,
    retry_limited: bool,
    /// An acceptable peer RST closed this connection; cleared by reset().
    reset_by_peer: bool,
}

const DEFAULT_MSS: usize = 536;

/// Minimum MSS we accept from the remote, same value as Linux's `TCP_MIN_SND_MSS`.
const MIN_REMOTE_MSS: usize = 48;

/// The window shift we advertise for a receive buffer of `rx_capacity` bytes: the smallest
/// that lets the 16-bit window field cover the buffer, at most 14 (RFC 7323 2.3).
fn rx_win_shift(rx_capacity: usize) -> u8 {
    let bits = usize::BITS - rx_capacity.leading_zeros();
    (bits.clamp(16, 30) - 16) as u8
}

impl<'a> Socket<'a> {
    #[allow(unused_comparisons)] // small usize platforms always pass rx_capacity check
    /// Create a socket using the given buffers. Outside this crate sockets come only from
    /// [`crate::iface::TcpSet::add_admitted`].
    pub(crate) fn new(
        rx_buffer: RxBuffer,
        tx_capacity: usize,
        tx_source: TxSource,
        tx_seg_bytes: usize,
    ) -> Socket<'a> {
        let rx_capacity = rx_buffer.capacity;
        let tx_queue = TxQueue::new(tx_capacity, tx_source);

        // From RFC 1323:
        // [...] the above constraints imply that 2 * the max window size must be less
        // than 2**31 [...] Thus, the shift count must be limited to 14 (which allows
        // windows of 2**30 = 1 Gbyte).
        #[cfg(not(target_pointer_width = "16"))] // Prevent overflow
        if rx_capacity > (1 << 30) {
            panic!("receiving buffer too large, cannot exceed 1 GiB")
        }

        Socket {
            state: State::Closed,
            timer: Timer::new(),
            rtte: SmoothedRtt::default(),
            rto_backoff: 0,
            tx_queue,
            tx_seg_bytes: u32::try_from(tx_seg_bytes).expect("TX segment bytes exceed u32"),
            lifetime: core::marker::PhantomData,
            rx_buffer,
            rx_refused_segments: 0,
            rx_fin_received: false,
            rx_fin_seq: None,
            hop_limit: None,
            mss_cap: None,
            orphaned: false,
            retry_limited: false,
            reset_by_peer: false,
            connection_mss_cap: None,
            initial_window: 1_048_576,
            listen_endpoint: IpListenEndpoint::default(),
            tuple: None,
            local_seq_no: TcpSeqNumber::default(),
            remote_seq_no: TcpSeqNumber::default(),
            remote_last_seq: TcpSeqNumber::default(),
            remote_max_seq: TcpSeqNumber::default(),
            remote_last_ack: None,
            remote_last_ack_is_marker: false,
            remote_last_win_bytes: 0,
            remote_win_len: 0,
            max_snd_wnd: 0,
            bytes_acked: 0,
            remote_win_seq: TcpSeqNumber::default(),
            remote_win_shift: rx_win_shift(rx_capacity),
            remote_win_scale: None,
            remote_has_sack: false,
            remote_mss: u16::try_from(DEFAULT_MSS).expect("default MSS exceeds u16"),
            rcv_mss: DEFAULT_MSS,
            local_rx_last_ack: TcpSeqNumber(0),
            local_rx_last_ack_valid: false,
            local_rx_last_seq: TcpSeqNumber(0),
            local_rx_last_seq_valid: false,
            local_rx_dup_acks: 0,
            pending_fast_retransmit: false,
            recover: TcpSeqNumber(0),
            recover_valid: false,
            retransmits: 0,
            loss_events: 0,
            in_rto_loss_episode: false,
            ack_delay_us: ACK_DELAY_DEFAULT.total_micros(),
            min_rto_us: MIN_RTO.total_micros(),
            initial_rto_us: DEFAULT_RTO.total_micros(),
            ack_delay_enabled: true,
            ack_at: Instant::ZERO,
            ack_kind: AckKind::Idle,
            challenge_ack_timer: Instant::from_secs(0),
            congestion_controller: Cubic::new(),
        }
    }

    /// Build a socket from `config`. Panics if `rx_capacity` exceeds 1 GiB or `mss_cap` is
    /// `Some(0)`.
    pub(crate) fn from_config(config: &Config, ip_mtu: usize, source: TxSource) -> Socket<'a> {
        let tx_seg_bytes = segment_payload(ip_mtu, config.mss_cap);
        let mut socket = Socket::new(
            RxBuffer::new(config.rx_capacity),
            config.tx_capacity,
            source,
            tx_seg_bytes,
        );
        socket.set_mss_cap(config.mss_cap);
        socket
    }

    #[cfg(test)]
    pub(crate) fn test_socket(rx_capacity: usize, tx_capacity: usize) -> Socket<'static> {
        Socket::new(
            RxBuffer::new(rx_capacity),
            tx_capacity,
            crate::tests::tx_test_source(1460),
            1460,
        )
    }

    fn local_rx_last_seq(&self) -> Option<TcpSeqNumber> {
        if self.local_rx_last_seq_valid {
            Some(self.local_rx_last_seq)
        } else {
            None
        }
    }

    fn set_local_rx_last_seq(&mut self, v: Option<TcpSeqNumber>) {
        (self.local_rx_last_seq, self.local_rx_last_seq_valid) = match v {
            Some(seq) => (seq, true),
            None => (TcpSeqNumber(0), false),
        };
    }

    fn local_rx_last_ack(&self) -> Option<TcpSeqNumber> {
        if self.local_rx_last_ack_valid {
            Some(self.local_rx_last_ack)
        } else {
            None
        }
    }

    fn set_local_rx_last_ack(&mut self, v: Option<TcpSeqNumber>) {
        (self.local_rx_last_ack, self.local_rx_last_ack_valid) = match v {
            Some(seq) => (seq, true),
            None => (TcpSeqNumber(0), false),
        };
    }

    fn recover(&self) -> Option<TcpSeqNumber> {
        if self.recover_valid {
            Some(self.recover)
        } else {
            None
        }
    }

    fn set_recover(&mut self, v: Option<TcpSeqNumber>) {
        (self.recover, self.recover_valid) = match v {
            Some(seq) => (seq, true),
            None => (TcpSeqNumber(0), false),
        };
    }

    fn ack_delay_timer(&self) -> AckDelayTimer {
        match self.ack_kind {
            AckKind::Idle => AckDelayTimer::Idle,
            AckKind::Waiting => AckDelayTimer::Waiting(self.ack_at),
            AckKind::Immediate => AckDelayTimer::Immediate,
        }
    }

    fn set_ack_delay_timer(&mut self, timer: AckDelayTimer) {
        (self.ack_at, self.ack_kind) = match timer {
            AckDelayTimer::Idle => (Instant::ZERO, AckKind::Idle),
            AckDelayTimer::Waiting(at) => (at, AckKind::Waiting),
            AckDelayTimer::Immediate => (Instant::ZERO, AckKind::Immediate),
        };
    }

    /// Return the ACK delay duration.
    ///
    /// See also the [set_ack_delay](#method.set_ack_delay) method.
    pub fn ack_delay(&self) -> Option<Duration> {
        self.ack_delay_enabled.then(|| Duration::from_micros(self.ack_delay_us))
    }

    fn recv_window(&self) -> usize {
        self.rx_buffer.capacity
    }

    /// Sequence number after all in-order bytes. The queued length can span multiple wraps.
    fn next_receive_seq(&self) -> TcpSeqNumber {
        TcpSeqNumber(self.remote_seq_no.0.wrapping_add(self.rx_buffer.store.in_order_len() as i32))
    }

    /// Return the current window field value, including scaling according to RFC 1323.
    ///
    /// Used in internal calculations as well as packet generation.
    #[inline]
    fn scaled_window(&self) -> u16 {
        self.scaled_window_with_last(self.last_scaled_window())
    }

    #[inline]
    fn scaled_window_with_last(&self, last_window: Option<u16>) -> u16 {
        let window = self.recv_window() >> self.remote_win_shift;
        let byte_window = self.rx_buffer.capacity >> self.remote_win_shift;
        let window =
            last_window.map_or(window, |last| window.max((last as usize).min(byte_window)));
        u16::try_from(window).unwrap_or(u16::MAX)
    }

    /// Return the last window field value, including scaling according to RFC 1323.
    ///
    /// Used in internal calculations as well as packet generation.
    ///
    /// Unlike `remote_last_win_bytes`, we take into account new packets received (but not acknowledged)
    /// since the last window update and adjust the window length accordingly. This ensures a fair
    /// comparison between the last window length and the new window length we're going to
    /// advertise.
    #[inline]
    fn last_scaled_window(&self) -> Option<u16> {
        if self.remote_last_ack_is_marker {
            return None;
        }
        let last_ack = self.remote_last_ack?;
        let next_ack = self.next_receive_seq();

        let last_win = self.remote_last_win_bytes as usize;
        let last_win_adjusted = if last_ack + last_win < next_ack {
            0
        } else {
            last_ack + last_win - next_ack
        };

        let shift = self.remote_win_shift;
        let rounded = (last_win_adjusted >> shift)
            + usize::from(last_win_adjusted & ((1usize << shift) - 1) != 0);
        Some(u16::try_from(rounded).unwrap_or(u16::MAX))
    }

    /// Set the ACK delay duration.
    ///
    /// By default, the ACK delay is set to 10ms.
    ///
    /// # Panics
    /// If the delay exceeds 60 s (the retransmission timeout cap): the TCP timer
    /// wheel only holds deadlines that close to the current time.
    pub fn set_ack_delay(&mut self, duration: Option<Duration>) {
        if let Some(duration) = duration {
            assert!(
                duration <= MAX_RTO,
                "ACK delay {duration} must not exceed {MAX_RTO}"
            );
        }
        self.ack_delay_us = duration.map_or(0, |duration| duration.total_micros());
        self.ack_delay_enabled = duration.is_some();
    }

    /// Send an owed ACK at the next egress instead of after the ACK delay.
    ///
    /// If in-order data has been received but not yet acknowledged, the next egress sends
    /// the ACK (alone, or on outgoing data). Otherwise this does nothing.
    pub fn ack_now(&mut self) {
        if self.ack_to_transmit() {
            self.set_ack_delay_timer(AckDelayTimer::Immediate);
        }
    }

    /// Set the IPv4 time-to-live value used in outgoing packets.
    ///
    /// A socket without an explicitly set hop limit value uses the default [IANA recommended]
    /// value (64).
    ///
    /// # Panics
    ///
    /// This function panics if a hop limit value of 0 is given. See [RFC 1122 § 3.2.1.7].
    ///
    /// [IANA recommended]: https://www.iana.org/assignments/ip-parameters/ip-parameters.xhtml
    /// [RFC 1122 § 3.2.1.7]: https://tools.ietf.org/html/rfc1122#section-3.2.1.7
    pub fn set_hop_limit(&mut self, hop_limit: Option<u8>) {
        // A host MUST NOT send a datagram with a hop limit value of 0
        if let Some(0) = hop_limit {
            panic!("the time-to-live value of a packet must not be zero")
        }

        self.hop_limit = hop_limit.and_then(core::num::NonZeroU8::new)
    }

    /// Cap the advertised MSS and outgoing segment payloads for the next connection.
    /// The cap survives reset and reconnect. `None` removes it; the local MTU and peer
    /// MSS still limit payloads. Admitted sockets take it from [`Config::mss_cap`].
    ///
    /// # Panics
    ///
    /// This function panics if `cap` is `Some(0)`.
    pub(crate) fn set_mss_cap(&mut self, cap: Option<u16>) {
        assert!(cap != Some(0), "MSS cap must not be zero");
        self.mss_cap = cap.and_then(core::num::NonZeroU16::new);
    }

    /// Set Cubic's initial congestion window in bytes. The default is 1 MiB.
    ///
    /// Set this before connect or listen. It applies when the handshake learns the
    /// send MSS and survives reset and reconnect. The peer's advertised window
    /// still limits how much data can be sent.
    ///
    /// # Panics
    ///
    /// This function panics if `bytes` is zero.
    pub fn set_initial_window(&mut self, bytes: usize) {
        assert!(bytes > 0);
        self.initial_window = bytes;
    }

    /// Return the minimum RTO floor (variance floor after RTT measurement).
    pub fn min_rto(&self) -> Duration {
        Duration::from_micros(self.min_rto_us)
    }

    /// Set the minimum RTO floor (variance floor after RTT measurement).
    ///
    /// Defaults to 50 ms. For sub-millisecond datacenter links this may be lowered
    /// (e.g. `Duration::from_micros(200)` or `Duration::from_millis(1)`). Survives
    /// reset and reconnect.
    ///
    /// # Panics
    ///
    /// Panics if `duration` is zero or exceeds 60 s (`MAX_RTO`).
    pub fn set_min_rto(&mut self, duration: Duration) {
        let micros = duration.total_micros();
        assert!(micros > 0, "min_rto must be nonzero");
        assert!(
            micros <= MAX_RTO.total_micros(),
            "min_rto must not exceed 60 s"
        );
        self.min_rto_us = micros;
    }

    /// Return the initial RTO used before the first RTT sample.
    pub fn initial_rto(&self) -> Duration {
        Duration::from_micros(self.initial_rto_us)
    }

    /// Set the initial RTO used before the first RTT sample.
    ///
    /// Defaults to 300 ms. For sub-millisecond datacenter links this may be lowered
    /// (e.g. `Duration::from_millis(1)` or `Duration::from_micros(500)`). Survives
    /// reset and reconnect.
    ///
    /// # Panics
    ///
    /// Panics if `duration` is zero or exceeds 60 s (`MAX_RTO`).
    pub fn set_initial_rto(&mut self, duration: Duration) {
        let micros = duration.total_micros();
        assert!(micros > 0, "initial_rto must be nonzero");
        assert!(
            micros <= MAX_RTO.total_micros(),
            "initial_rto must not exceed 60 s"
        );
        self.initial_rto_us = micros;
    }

    /// Fix this socket's base RTO for timer-ordering tests; see `SmoothedRtt::seed`.
    #[cfg(test)]
    pub(crate) fn seed_rto(&mut self, rto: Duration) {
        self.rtte.seed(rto);
    }

    fn retransmission_timeout(&self) -> Duration {
        // The base is at most 60 s, so 26 doublings cannot overflow and always reach the cap.
        let micros = self
            .rtte
            .retransmission_timeout(self.min_rto_us, self.initial_rto_us)
            .total_micros()
            .checked_mul(1u64 << self.rto_backoff.min(26))
            .expect("RTO duration overflow");
        Duration::from_micros(micros.min(MAX_RTO.total_micros()))
    }

    /// Return the listen endpoint
    #[inline]
    pub fn listen_endpoint(&self) -> IpListenEndpoint {
        self.listen_endpoint
    }

    /// Return the local endpoint, or None if not connected.
    #[inline]
    pub fn local_endpoint(&self) -> Option<IpEndpoint> {
        Some(self.tuple?.local)
    }

    /// Return the remote endpoint, or None if not connected.
    #[inline]
    pub fn remote_endpoint(&self) -> Option<IpEndpoint> {
        Some(self.tuple?.remote)
    }

    /// Successful emissions occupying sequence space and starting below the
    /// highest sequence number sent.
    /// Counts data, SYN, FIN and repeated probe bytes once before TSO splitting.
    /// Failed emissions and pure ACKs count nothing.
    /// Kept until `reset()` runs: listen/connect, TIME-WAIT expiry, or a peer reset
    /// that re-arms Listen. Abort and other closes keep the count until then.
    pub fn retransmits(&self) -> u64 {
        self.retransmits
    }

    /// Fast-retransmit entries plus the first RTO expiry since SND.UNA advanced.
    /// Further RTO expiries share the episode until an ACK advances SND.UNA.
    /// Kept until `reset()` runs: listen/connect, TIME-WAIT expiry, or a peer reset
    /// that re-arms Listen. Abort and other closes keep the count until then.
    pub fn loss_events(&self) -> u64 {
        self.loss_events
    }

    /// Cubic's current congestion window, in bytes.
    pub fn congestion_window(&self) -> usize {
        self.congestion_controller.window()
    }

    /// Cubic's slow-start threshold, in bytes; usize::MAX before loss.
    pub fn ssthresh(&self) -> usize {
        self.congestion_controller.ssthresh()
    }

    /// Return the connection state, in terms of the TCP state machine.
    #[inline]
    pub fn state(&self) -> State {
        self.state
    }

    /// Whether an acceptable RST from the peer closed the connection (false after connect/listen).
    #[inline]
    pub fn reset_by_peer(&self) -> bool {
        self.reset_by_peer
    }

    pub(crate) fn reset(&mut self) {
        self.rx_buffer.store.clear();
        self.rx_fin_received = false;
        self.reset_protocol();
    }

    pub(crate) fn finish_time_wait(&mut self) {
        if self.orphaned {
            self.reset();
        } else {
            self.reset_protocol();
        }
    }

    /// Return a passive-open SYN-RECEIVED socket to LISTEN on its listen endpoint.
    fn relisten(&mut self) {
        let listen_endpoint = self.listen_endpoint;
        self.reset();
        self.listen_endpoint = listen_endpoint;
        self.set_state(State::Listen);
    }

    fn reset_protocol(&mut self) {
        self.state = State::Closed;
        self.orphaned = false;
        self.retry_limited = false;
        self.reset_by_peer = false;
        self.connection_mss_cap = self.mss_cap;
        self.timer = Timer::new();
        self.rtte = SmoothedRtt::default();
        self.rto_backoff = 0;
        self.tx_queue.clear();
        self.rx_refused_segments = 0;
        self.rx_fin_seq = None;
        self.listen_endpoint = IpListenEndpoint::default();
        self.tuple = None;
        self.local_seq_no = TcpSeqNumber::default();
        self.remote_seq_no = TcpSeqNumber::default();
        self.remote_last_seq = TcpSeqNumber::default();
        self.remote_max_seq = TcpSeqNumber::default();
        self.remote_last_ack = None;
        self.remote_last_ack_is_marker = false;
        self.remote_last_win_bytes = 0;
        self.remote_win_len = 0;
        self.max_snd_wnd = 0;
        self.bytes_acked = 0;
        self.remote_win_seq = TcpSeqNumber::default();
        self.remote_win_scale = None;
        self.remote_win_shift = rx_win_shift(self.rx_buffer.capacity);
        self.remote_mss = u16::try_from(DEFAULT_MSS).expect("default MSS exceeds u16");
        self.rcv_mss = DEFAULT_MSS;
        self.remote_has_sack = false;
        self.set_local_rx_last_seq(None);
        self.set_local_rx_last_ack(None);
        self.local_rx_dup_acks = 0;
        self.pending_fast_retransmit = false;
        self.set_recover(None);
        self.retransmits = 0;
        self.loss_events = 0;
        self.in_rto_loss_episode = false;
        self.set_ack_delay_timer(AckDelayTimer::Idle);
        self.challenge_ack_timer = Instant::from_secs(0);
        self.congestion_controller = Cubic::new();
    }

    /// Start listening on the given endpoint.
    ///
    /// This function returns `Err(Error::InvalidState)` if the socket was already open
    /// (see [is_open](#method.is_open)), and `Err(Error::Unaddressable)`
    /// if the port in the given endpoint is zero. Applications listen through
    /// [`TcpSet::listen`](crate::iface::TcpSet::listen), which registers the listener at once.
    pub(crate) fn listen<T>(&mut self, local_endpoint: T) -> Result<(), ListenError>
    where
        T: Into<IpListenEndpoint>,
    {
        let local_endpoint = local_endpoint.into();
        if local_endpoint.port == 0 {
            return Err(ListenError::Unaddressable);
        }

        if self.is_open() {
            // If we were already listening to same endpoint there is nothing to do; exit early.
            //
            // In the past listening on an socket that was already listening was an error,
            // however this makes writing an acceptor loop with multiple sockets impossible.
            // Without this early exit, if you tried to listen on a socket that's already listening you'll
            // immediately get an error. The only way around this is to abort the socket first
            // before listening again, but this means that incoming connections can actually
            // get aborted between the abort() and the next listen().
            if matches!(self.state, State::Listen) && self.listen_endpoint == local_endpoint {
                return Ok(());
            } else {
                return Err(ListenError::InvalidState);
            }
        }

        self.reset();
        self.listen_endpoint = local_endpoint;
        self.tuple = None;
        self.set_state(State::Listen);
        Ok(())
    }

    /// Connect to a given endpoint.
    ///
    /// The local port must be provided explicitly. Assuming `fn get_ephemeral_port() -> u16`
    /// allocates a port between 49152 and 65535, a connection may be established as follows:
    ///
    /// The local address may optionally be provided.
    ///
    /// This function returns an error if the socket was open; see [is_open](#method.is_open).
    /// It also returns an error if the local or remote port is zero, if the remote address
    /// is unspecified, or if an explicit local address is not one of the interface's.
    /// Applications connect through [`TcpSet::connect`](crate::iface::TcpSet::connect).
    pub(crate) fn connect<T, U>(
        &mut self,
        cx: &mut Context,
        remote_endpoint: T,
        local_endpoint: U,
    ) -> Result<(), ConnectError>
    where
        T: Into<IpEndpoint>,
        U: Into<IpListenEndpoint>,
    {
        let remote_endpoint: IpEndpoint = remote_endpoint.into();
        let local_endpoint: IpListenEndpoint = local_endpoint.into();

        let local_endpoint = self.connect_local_endpoint(cx, remote_endpoint, local_endpoint)?;

        let tuple = Tuple {
            local: local_endpoint,
            remote: remote_endpoint,
        };
        self.reset();
        self.tuple = Some(tuple);
        self.set_connection_mss_cap(cx, remote_endpoint.addr);
        self.set_state(State::SynSent);

        let seq = Self::random_seq_no(cx, tuple);
        self.local_seq_no = seq;
        self.remote_last_seq = seq;
        self.remote_max_seq = seq;
        Ok(())
    }

    /// Validate a connect and resolve its local endpoint without changing the socket.
    pub(crate) fn connect_local_endpoint(
        &self,
        cx: &Context,
        remote_endpoint: IpEndpoint,
        local_endpoint: IpListenEndpoint,
    ) -> Result<IpEndpoint, ConnectError> {
        if self.is_open() {
            return Err(ConnectError::InvalidState);
        }
        if remote_endpoint.port == 0 || remote_endpoint.addr.is_unspecified() {
            return Err(ConnectError::Unaddressable);
        }
        if local_endpoint.port == 0 {
            return Err(ConnectError::Unaddressable);
        }

        // If local address is not provided, choose it automatically.
        let local_endpoint = IpEndpoint {
            addr: match local_endpoint.addr {
                Some(addr) => {
                    // A flow's local address must be ours: inbound segments that match a flow
                    // are delivered without checking their destination.
                    if addr.is_unspecified() || !cx.has_ip_addr(addr) {
                        return Err(ConnectError::Unaddressable);
                    }
                    addr
                }
                None => cx
                    .get_source_address(&remote_endpoint.addr)
                    .ok_or(ConnectError::Unaddressable)?,
            },
            port: local_endpoint.port,
        };

        if local_endpoint.addr.version() != remote_endpoint.addr.version() {
            return Err(ConnectError::Unaddressable);
        }

        Ok(local_endpoint)
    }

    #[cfg(test)]
    fn random_seq_no(_cx: &mut Context, _tuple: Tuple) -> TcpSeqNumber {
        TcpSeqNumber(10000)
    }

    #[cfg(not(test))]
    fn random_seq_no(cx: &mut Context, tuple: Tuple) -> TcpSeqNumber {
        initial_seq_no(cx.tcp_isn_secret, tuple, cx.now())
    }

    /// Close the transmit half of the full-duplex connection.
    /// In SYN-RECEIVED, reset the connection because the peer is not synchronized for a FIN.
    ///
    /// Note that there is no corresponding function for the receive half of the full-duplex
    /// connection; only the remote end can close it. If you no longer wish to receive any
    /// data and would like to reuse the socket right away, use [abort](#method.abort).
    /// Applications close through [`TcpSet::close`](crate::iface::TcpSet::close).
    pub(crate) fn close(&mut self) {
        match self.state {
            // In the LISTEN state there is no established connection.
            State::Listen => self.set_state(State::Closed),
            // In the SYN-SENT state the remote endpoint is not yet synchronized and, upon
            // receiving an RST, will abort the connection.
            State::SynSent => self.set_state(State::Closed),
            // In SYN-RECEIVED, reset because the peer is not synchronized for a FIN.
            State::SynReceived => self.abort(),
            // In the ESTABLISHED and CLOSE-WAIT states the transmit half
            // of the connection is open, and needs to be explicitly closed with a FIN.
            State::Established => self.set_state(State::FinWait1),
            State::CloseWait => self.set_state(State::LastAck),
            // In the FIN-WAIT-1, FIN-WAIT-2, CLOSING, LAST-ACK, TIME-WAIT and CLOSED states,
            // the transmit half of the connection is already closed, and no further
            // action is needed.
            State::FinWait1
            | State::FinWait2
            | State::Closing
            | State::TimeWait
            | State::LastAck
            | State::Closed => (),
        }
    }

    /// Applies the orphan retry limit without changing socket ownership.
    /// Failed emission rearms the retry timer, so persistent egress failure also reaches the limit.
    pub fn limit_retries(&mut self) {
        self.retry_limited = true;
    }

    pub(crate) fn orphan(&mut self, now: Instant) {
        if self.recv_queue() > 0
            && matches!(self.state, State::SynReceived | State::Established | State::FinWait1
                        | State::FinWait2 | State::CloseWait | State::Closing | State::LastAck)
        {
            self.discard_received();
            self.abort();
        } else if self.state == State::SynSent {
            // Linux tcp_close: SYN-SENT goes to CLOSED without sending anything.
            self.reset();
        } else {
            self.close();
        }
        self.orphaned = true;
        if self.state == State::FinWait2 {
            self.timer.set_for_orphan_fin_wait_2(now);
        }
    }

    /// Aborts the connection, if any.
    ///
    /// This function instantly closes the socket. One reset packet will be sent to the remote
    /// endpoint.
    ///
    /// In terms of the TCP state machine, the socket may be in any state and is moved to
    /// the `CLOSED` state. Applications abort through
    /// [`TcpSet::abort`](crate::iface::TcpSet::abort).
    pub(crate) fn abort(&mut self) {
        self.set_state(State::Closed);
    }

    /// Return whether the socket is passively listening for incoming connections.
    ///
    /// In terms of the TCP state machine, the socket must be in the `LISTEN` state.
    #[inline]
    pub fn is_listening(&self) -> bool {
        match self.state {
            State::Listen => true,
            _ => false,
        }
    }

    /// Return whether the socket is open.
    ///
    /// This function returns true if the socket will process incoming or dispatch outgoing
    /// packets. Note that this does not mean that it is possible to send or receive data through
    /// the socket; for that, use [can_send](#method.can_send) or [can_recv](#method.can_recv).
    ///
    /// In terms of the TCP state machine, the socket must not be in the `CLOSED`
    /// or `TIME-WAIT` states.
    #[inline]
    pub fn is_open(&self) -> bool {
        match self.state {
            State::Closed => false,
            State::TimeWait => false,
            _ => true,
        }
    }

    /// Return whether a connection is active.
    ///
    /// This function returns true if the socket is actively exchanging packets with
    /// a remote endpoint. Note that this does not mean that it is possible to send or receive
    /// data through the socket; for that, use [can_send](#method.can_send) or
    /// [can_recv](#method.can_recv).
    ///
    /// If a connection is established, [abort](#method.close) will send a reset to
    /// the remote endpoint.
    ///
    /// In terms of the TCP state machine, the socket must not be in the `CLOSED`, `TIME-WAIT`,
    /// or `LISTEN` state.
    #[inline]
    pub fn is_active(&self) -> bool {
        match self.state {
            State::Closed => false,
            State::TimeWait => false,
            State::Listen => false,
            _ => true,
        }
    }

    /// Return whether the transmit half of the full-duplex connection is open.
    ///
    /// This function returns true if it's possible to send data and have it arrive
    /// to the remote endpoint. However, it does not make any guarantees about the state
    /// of the transmit buffer, and even if it returns true, [send](#method.send) may
    /// not be able to enqueue any octets.
    ///
    /// In terms of the TCP state machine, the socket must be in the `ESTABLISHED` or
    /// `CLOSE-WAIT` state.
    #[inline]
    pub fn may_send(&self) -> bool {
        match self.state {
            State::Established => true,
            // In CLOSE-WAIT, the remote endpoint has closed our receive half of the connection
            // but we still can transmit indefinitely.
            State::CloseWait => true,
            _ => false,
        }
    }

    /// Return whether the receive half of the full-duplex connection is open.
    ///
    /// This function returns true if it's possible to receive data from the remote endpoint.
    /// It will return true while there is data in the receive buffer, and if there isn't,
    /// as long as the remote endpoint has not closed the connection.
    ///
    /// In terms of the TCP state machine, the socket must be in the `ESTABLISHED`,
    /// `FIN-WAIT-1`, or `FIN-WAIT-2` state, or have data in the receive buffer instead.
    #[inline]
    pub fn may_recv(&self) -> bool {
        match self.state {
            State::Established => true,
            // In FIN-WAIT-1/2, we have closed our transmit half of the connection but
            // we still can receive indefinitely.
            State::FinWait1 | State::FinWait2 => true,
            // If we have something in the receive buffer, we can receive that.
            _ if self.can_recv() => true,
            _ => false,
        }
    }

    /// Check whether the transmit half of the full-duplex connection is open
    /// (see [may_send](#method.may_send)), and the transmit buffer is not full.
    /// This does not check whether the shared frame pool can supply another frame.
    #[inline]
    pub fn can_send(&self) -> bool {
        if !self.may_send() {
            return false;
        }
        if self.max_segment_payload().is_none() {
            return false;
        }
        self.tx_queue.byte_room() != 0
    }

    /// Return the configured advertised receive window target.
    #[inline]
    pub fn recv_capacity(&self) -> usize {
        self.rx_buffer.capacity
    }

    /// Return the number of out-of-order segments refused because the socket already held
    /// `MAX_OUT_OF_ORDER_VIEWS` frames past its first gap.
    pub fn rx_refused_segments(&self) -> u32 {
        self.rx_refused_segments
    }

    /// Return the maximum number of bytes inside the transmit buffer.
    #[inline]
    pub fn send_capacity(&self) -> usize {
        self.tx_queue.byte_capacity()
    }

    /// Check whether the receive buffer is not empty.
    #[inline]
    pub fn can_recv(&self) -> bool {
        self.rx_buffer.store.in_order_len() > 0
    }

    /// Return the current effective MSS after the peer is synchronized.
    pub fn max_segment_payload(&self) -> Option<usize> {
        if !matches!(self.state, State::Established | State::FinWait1 | State::FinWait2
                     | State::CloseWait | State::Closing | State::LastAck | State::TimeWait)
        {
            return None;
        }
        Some(
            (self.tx_seg_bytes as usize)
                .min(self.connection_mss_cap.map(core::num::NonZeroU16::get)
                    .map_or(usize::MAX, usize::from))
                .min(usize::from(self.remote_mss)),
        )
    }

    /// Return the free transmit bytes available to `send_frame`.
    /// This does not account for availability of frames from the shared pool.
    pub fn frame_send_room(&self) -> usize {
        if !self.may_send() || self.max_segment_payload().is_none() {
            return 0;
        }
        self.tx_queue.byte_room()
    }

    /// Enqueue one owned frame. A frame that fits whole into the unsent tail frame without
    /// making it longer than one segment is copied there, so small writes share a segment;
    /// otherwise the frame is its own send-queue entry. A frame longer than the current
    /// segment payload is sent as borrowed cuts, copying only when a segment spans frames.
    pub fn send_frame(&mut self, frame: ImmutableFrame) -> Result<(), (ImmutableFrame, SendFrameError)> {
        if frame.ctx() != self.tx_queue.source().origin() {
            return Err((frame, SendFrameError::Foreign));
        }
        if !self.may_send() {
            return Err((frame, SendFrameError::InvalidState));
        }
        if frame.is_empty() {
            return Err((frame, SendFrameError::Empty));
        }
        debug_assert!(self.max_segment_payload().is_some(), "sendable TCP socket is not synchronized");
        if frame.len() > self.tx_queue.byte_room() {
            return Err((frame, SendFrameError::Full));
        }
        let sent = self.sent_payload_bytes();
        let segment = self.max_segment_payload().unwrap_or(0);
        if frame.len() <= self.tx_queue.tail_room(sent, segment) {
            self.tx_queue.append_tail(sent, &frame, segment);
        } else {
            self.tx_queue.push(frame);
        }
        Ok(())
    }

    /// Enqueue a sequence of octets to be sent, and fill it from a slice.
    ///
    /// This returns the number of octets enqueued, limited by free transmit bytes and
    /// available frames in the shared pool; it may return zero.
    ///
    pub fn send_slice(&mut self, data: &[u8]) -> Result<usize, SendError> {
        if !self.may_send() {
            return Err(SendError::InvalidState);
        }
        // One segment per frame, so each goes out whole when the window allows.
        let frame_payload = self.max_segment_payload().expect("sendable TCP socket is not synchronized");
        let mut written = self.tx_queue.append_tail(self.sent_payload_bytes(), data, frame_payload);
        while written < data.len() && self.tx_queue.byte_room() != 0 {
            let Some(mut buf) = self.tx_queue.source().alloc() else {
                break;
            };
            let count = (data.len() - written)
                .min(frame_payload)
                .min(self.tx_queue.byte_room())
                .min(buf.len());
            if count == 0 {
                break;
            }
            buf.as_mut()[..count].copy_from_slice(&data[written..written + count]);
            buf.truncate(count);
            self.tx_queue.push(buf.freeze());
            written += count;
        }
        Ok(written)
    }

    fn recv_error_check(&mut self) -> Result<(), RecvError> {
        // We may have received some data inside the initial SYN, but until the connection
        // is fully open we must not dequeue any data, as it may be overwritten by e.g.
        // another (stale) SYN. (We do not support TCP Fast Open.)
        if !self.may_recv() {
            if self.rx_fin_received {
                return Err(RecvError::Finished);
            }
            return Err(RecvError::InvalidState);
        }

        Ok(())
    }

    /// Drain the next whole in-order frame, or return None when no data is queued.
    /// Frames retain their shared RX pool buffers until dropped.
    /// After a FIN, queued frames are drained before returning RecvError::Finished.
    /// Other closed receive states return RecvError::InvalidState.
    #[inline(always)]
    pub fn recv(&mut self) -> Result<Option<TcpFrame>, RecvError> {
        self.recv_error_check()?;
        let Some(frame) = self.rx_buffer.store.pop_front() else {
            return Ok(None);
        };
        self.remote_seq_no = TcpSeqNumber(self.remote_seq_no.0.wrapping_add(frame.len() as i32));
        Ok(Some(TcpFrame(frame)))
    }

    /// Return the amount of octets queued in the transmit buffer.
    ///
    /// Note that the Berkeley sockets interface does not have an equivalent of this API.
    pub fn send_queue(&self) -> usize {
        self.tx_queue.len()
    }

    fn sent_payload_bytes(&self) -> usize {
        self.remote_max_seq - self.local_seq_no
    }

    /// Number of octets transmitted but not yet ACKed.
    fn flight_size(&self) -> usize {
        self.remote_last_seq - self.local_seq_no
    }

    /// The MSS we advertise: what our IP MTU and connection cap allow for TCP payload.
    fn local_mss(&self, cx: &Context) -> usize {
        let ip_header_len = match self.tuple.unwrap().local.addr {
            IpAddress::Ipv4(_) => crate::wire::IPV4_HEADER_LEN,
        };
        cx.ip_mtu()
            .checked_sub(ip_header_len + TCP_HEADER_LEN)
            .expect("interface MTU too small for TCP")
            .min(self.connection_mss_cap.map(core::num::NonZeroU16::get)
                .map_or(usize::MAX, usize::from))
    }

    fn set_connection_mss_cap(&mut self, cx: &Context, remote: IpAddress) {
        self.connection_mss_cap = self.mss_cap;
        {
            let path = cx.path_ip_mtu(&remote);
            if path < cx.ip_mtu() {
                let cap = path.checked_sub(crate::wire::IPV4_HEADER_LEN + TCP_HEADER_LEN)
                    .expect("path MTU too small for TCP");
                let cap = u16::try_from(cap).expect("path MSS exceeds u16");
                self.connection_mss_cap = core::num::NonZeroU16::new(
                    self.mss_cap.map_or(cap, |app| app.get().min(cap)),
                );
            }
        }
    }

    /// Payload bytes of a full-sized segment (SMSS): the smaller of what our MTU and
    /// the remote's MSS allow.
    fn effective_mss(&self, cx: &Context) -> usize {
        self.local_mss(cx).min(usize::from(self.remote_mss))
    }

    fn cwnd_remaining(&self) -> usize {
        self.congestion_controller
            .window()
            .saturating_sub(self.flight_size())
    }

    /// Sequence number of a segment that occupies no sequence space: the highest
    /// sequence number sent, or the right edge of the remote window if the window
    /// shrank below it by at least one unit of the remote's window scale (Linux
    /// tcp_acceptable_seq; Linux measures the unit by its own receive scale, but the
    /// remote's scale is what rounds the edge it advertises). A zero window gets no
    /// such tolerance: the highest sequence sent then passes the edge by a zero
    /// window probe byte, which Linux never sends, and the remote drops a segment
    /// past its zero window. Not remote_last_seq: after a retransmission timeout it
    /// can be below the remote's RCV.NXT, and the remote would drop the segment
    /// without reading its ACK.
    fn acceptable_seq(&self) -> TcpSeqNumber {
        let win_right_edge = self.local_seq_no + self.remote_win_len as usize;
        let scale_unit = 1usize << self.remote_win_scale.unwrap_or(0);
        if self.remote_max_seq <= win_right_edge
            || (self.remote_win_len != 0
                && self.remote_max_seq - win_right_edge < scale_unit)
        {
            self.remote_max_seq
        } else {
            win_right_edge
        }
    }

    /// Return the number of in-order octets queued in the receive buffer.
    /// This includes all queued frames.
    ///
    /// Note that the Berkeley sockets interface does not have an equivalent of this API.
    pub fn recv_queue(&self) -> usize {
        self.rx_buffer.store.in_order_len()
    }

    pub(crate) fn discard_received(&mut self) {
        self.remote_seq_no = self.next_receive_seq();
        self.rx_buffer.store.clear();
    }

    /// Frames held past the first gap.
    pub(crate) fn out_of_order_views(&self) -> usize {
        self.rx_buffer.store.out_of_order_views()
    }

    /// Release up to `limit` frames held past the first gap, the farthest from the in-order
    /// data first, and return how many; in-order data stays. A FIN past the gap lies beyond all
    /// that data, so it goes with the first frame released. The peer resends what went.
    pub(crate) fn prune_out_of_order(&mut self, limit: usize) -> usize {
        let released = self.rx_buffer.store.drop_out_of_order(limit);
        if released != 0 {
            self.rx_fin_seq = None;
        }
        released
    }

    fn set_state(&mut self, state: State) {
        if self.state != state {
            tcp_trace!("state={}=>{}", self.state, state);
        }

        self.state = state;
        if state == State::Closed {
            self.set_recover(None);
            self.pending_fast_retransmit = false;
        }
    }

    pub(crate) fn reply(ip_repr: &IpRepr, repr: &TcpRepr) -> (IpRepr, TcpRepr<'static>) {
        let reply_repr = TcpRepr {
            src_port: repr.dst_port,
            dst_port: repr.src_port,
            control: TcpControl::None,
            seq_number: TcpSeqNumber(0),
            ack_number: None,
            window_len: 0,
            window_scale: None,
            max_seg_size: None,
            sack_permitted: false,
            sack_ranges: [None, None, None],
            timestamp: None,
            payload: &[],
        };
        let ip_reply_repr = IpRepr::new(
            ip_repr.dst_addr(),
            ip_repr.src_addr(),
            IpProtocol::Tcp,
            reply_repr.buffer_len(),
            64,
        );
        (ip_reply_repr, reply_repr)
    }

    pub(crate) fn rst_reply(ip_repr: &IpRepr, repr: &TcpRepr) -> (IpRepr, TcpRepr<'static>) {
        debug_assert!(repr.control != TcpControl::Rst);

        let (ip_reply_repr, mut reply_repr) = Self::reply(ip_repr, repr);

        // See https://www.snellman.net/blog/archive/2016-02-01-tcp-rst/ for explanation
        // of why we sometimes send an RST and sometimes an RST|ACK
        reply_repr.control = TcpControl::Rst;
        reply_repr.seq_number = repr.ack_number.unwrap_or_default();
        if repr.control == TcpControl::Syn && repr.ack_number.is_none() {
            reply_repr.ack_number = Some(repr.seq_number + repr.segment_len());
        }

        (ip_reply_repr, reply_repr)
    }

    fn sack_ranges(&self) -> impl Iterator<Item = (TcpSeqNumber, TcpSeqNumber)> + '_ {
        let ack = self.next_receive_seq();
        let mut ranges = self.rx_buffer.store.out_of_order_ranges()
            .map(move |(left, right)| (ack + left, ack + right)).peekable();
        let mut fin_seq = self.rx_fin_seq;
        core::iter::from_fn(move || {
            let Some(&(left, right)) = ranges.peek() else {
                return fin_seq.take().map(|seq| (seq, seq + 1));
            };
            if let Some(seq) = fin_seq {
                if seq + 1 < left {
                    fin_seq = None;
                    return Some((seq, seq + 1));
                }
                if seq <= right {
                    fin_seq = None;
                    ranges.next();
                    let mut right = right.max(seq + 1);
                    while let Some(&(next_left, next_right)) = ranges.peek()
                        && next_left <= right
                    {
                        ranges.next();
                        right = right.max(next_right);
                    }
                    return Some((left.min(seq), right));
                }
            }
            ranges.next()
        })
    }

    /// SACK blocks for an ACK, empty unless the peer negotiated SACK. A D-SACK range
    /// (RFC 2883) comes first, then the held range containing the latest received segment
    /// (RFC 2018), else the lowest held range, then the other held ranges in sequence order,
    /// up to the three blocks the option holds. Only wholly duplicate segments get a D-SACK;
    /// a segment that is partly duplicate and partly new gets none, unlike Linux.
    fn sack_blocks(&self, dsack: Option<(TcpSeqNumber, TcpSeqNumber)>) -> [Option<(u32, u32)>; 3] {
        let mut blocks = [None; 3];
        if !self.remote_has_sack {
            return blocks;
        }
        let block = |(left, right): (TcpSeqNumber, TcpSeqNumber)| Some((left.0 as u32, right.0 as u32));
        let mut next = 0;
        if let Some(range) = dsack {
            blocks[0] = block(range);
            next = 1;
        }
        if self.rx_buffer.store.out_of_order_span() == 0 && self.rx_fin_seq.is_none() {
            return blocks;
        }
        let first = self
            .local_rx_last_seq()
            .and_then(|seq| self.sack_ranges().find(|&(left, right)| left <= seq && seq <= right))
            .or_else(|| self.sack_ranges().next());
        let rest = self.sack_ranges().filter(|&range| Some(range) != first);
        for (slot, range) in blocks[next..].iter_mut().zip(first.into_iter().chain(rest)) {
            *slot = block(range);
        }
        blocks
    }

    /// Builds a pure-ACK (or SACK) reply to `repr`. The socket records what it acknowledged
    /// only once the interface reports the reply sent (`reply_sent`), as egress dispatch does
    /// after `TxToken::consume`; a reply dropped for lack of TX room or a neighbor
    /// (`reply_dropped`) leaves the cumulative ACK owed, so the next egress sends it. A dropped
    /// reply whose ack number and window don't move (a duplicate ACK, D-SACK or challenge ACK)
    /// leaves nothing owed: the peer's next segment brings another duplicate ACK or D-SACK, but
    /// a dropped challenge ACK has used its rate limit, so the next waits out its 500 ms.
    fn ack_reply(
        &mut self,
        ip_repr: &IpRepr,
        repr: &TcpRepr,
        dsack: Option<(TcpSeqNumber, TcpSeqNumber)>,
    ) -> (IpRepr, TcpRepr<'static>) {
        let (mut ip_reply_repr, mut reply_repr) = Self::reply(ip_repr, repr);

        // From RFC 793:
        // [...] an empty acknowledgment segment containing the current send-sequence number
        // and an acknowledgment indicating the next sequence number expected
        // to be received.
        reply_repr.seq_number = self.acceptable_seq();
        reply_repr.ack_number = Some(self.next_receive_seq());

        // From RFC 1323:
        // The window field [...] of every outgoing segment, with the exception of SYN
        // segments, is right-shifted by [advertised scale value] bits[...]
        reply_repr.window_len = self.scaled_window();

        // This reply carries our ACK but leaves the delayed-ACK timer alone; only egress
        // dispatch resets it. If the timer was Immediate, the next small in-order segment is
        // ACKed at once instead of after the delay: at most one early pure ACK. Accepted, since
        // clearing it here would add work to every reply.

        // RFC 2018: the first SACK block covers the segment that triggered this ACK, unless
        // that segment advanced the acknowledgment number.
        reply_repr.sack_ranges = self.sack_blocks(dsack);

        // Since the sACK option may have changed the length of the payload, update that.
        ip_reply_repr.set_payload_len(reply_repr.buffer_len());
        (ip_reply_repr, reply_repr)
    }

    /// The interface sent `reply`, an ingress reply this socket returned from `process`. A
    /// pure ACK records what it acknowledged and advertised; an RST records nothing.
    pub(crate) fn reply_sent(&mut self, reply: &TcpRepr) {
        if reply.control == TcpControl::None {
            self.remote_last_ack = reply.ack_number;
            self.remote_last_ack_is_marker = false;
            self.remote_last_win_bytes = u32::from(reply.window_len) << self.remote_win_shift;
        }
    }

    /// The interface dropped this socket's ingress reply (no TX room, or no neighbor yet).
    /// The ACK stays owed and is due now, so the next egress sends it.
    pub(crate) fn reply_dropped(&mut self) {
        self.set_ack_delay_timer(AckDelayTimer::Immediate);
    }

    fn challenge_ack_allowed(&mut self, cx: &mut Context) -> bool {
        if cx.now() < self.challenge_ack_timer {
            return false;
        }

        self.challenge_ack_timer = cx.now() + Duration::from_millis(500);
        true
    }

    #[cold]
    fn challenge_ack_reply(
        &mut self,
        cx: &mut Context,
        ip_repr: &IpRepr,
        repr: &TcpRepr,
    ) -> Option<(IpRepr, TcpRepr<'static>)> {
        if !self.challenge_ack_allowed(cx) {
            return None;
        }

        Some(self.ack_reply(ip_repr, repr, None))
    }

    fn out_of_window_reply(
        &mut self,
        cx: &mut Context,
        ip_repr: &IpRepr,
        repr: &TcpRepr,
    ) -> Option<(IpRepr, TcpRepr<'static>)> {
        // Data and FIN consume sequence space and need ACKs to recover from
        // lost ACKs or window probes. SYN challenge ACKs remain rate-limited.
        if repr.control == TcpControl::Fin
            || (!repr.payload.is_empty()
                && matches!(repr.control, TcpControl::None | TcpControl::Psh))
        {
            // Data entirely below RCV.NXT is a duplicate: report it as D-SACK (RFC 2883).
            // Not in TIME-WAIT, whose Linux ACK carries no SACK option.
            let end = repr.seq_number + repr.payload.len();
            let dsack = (!repr.payload.is_empty()
                && self.state != State::TimeWait
                && end <= self.next_receive_seq())
                .then_some((repr.seq_number, end));
            return Some(self.ack_reply(ip_repr, repr, dsack));
        }

        self.challenge_ack_reply(cx, ip_repr, repr)
    }

    pub(crate) fn time_wait_accepts_syn(&self, repr: &TcpRepr) -> bool {
        if self.state != State::TimeWait
            || !matches!(repr.control, TcpControl::Syn | TcpControl::SynFin)
            || repr.ack_number.is_some()
        {
            return false;
        }
        self.next_receive_seq() < repr.seq_number
    }

    pub(crate) fn accepts(&self, _cx: &mut Context, ip_repr: &IpRepr, repr: &TcpRepr) -> bool {
        if self.state == State::Closed {
            return false;
        }

        // If we're still listening for SYNs and the packet has an ACK or a RST,
        // it cannot be destined to this socket, but another one may well listen
        // on the same local endpoint.
        if self.state == State::Listen
            && (repr.ack_number.is_some() || repr.control == TcpControl::Rst)
        {
            return false;
        }

        if let Some(tuple) = &self.tuple {
            // Reject packets not matching the 4-tuple
            ip_repr.dst_addr() == tuple.local.addr
                && repr.dst_port == tuple.local.port
                && ip_repr.src_addr() == tuple.remote.addr
                && repr.src_port == tuple.remote.port
        } else {
            // We're listening, reject packets not matching the listen endpoint.
            let addr_ok = match self.listen_endpoint.addr {
                Some(addr) => ip_repr.dst_addr() == addr,
                None => true,
            };
            addr_ok && repr.dst_port != 0 && repr.dst_port == self.listen_endpoint.port
        }
    }

    fn receive_fin(&mut self, cx: &mut Context, ack_of_fin: bool) {
        self.remote_seq_no += 1;
        self.rx_fin_received = true;
        self.rx_fin_seq = None;
        match self.state {
            State::SynReceived | State::Established => self.set_state(State::CloseWait),
            State::FinWait1 if !ack_of_fin => self.set_state(State::Closing),
            State::FinWait1 | State::FinWait2 => {
                self.set_state(State::TimeWait);
                self.timer.set_for_close(cx.now());
            }
            _ => unreachable!(),
        }
    }

    pub(crate) fn commit_rx(&mut self, mut frame: RxBuf, pending: PendingRxCommit) {
        let start = pending
            .payload_start
            .checked_sub(frame.as_slice().as_ptr() as usize)
            .expect("TCP payload starts before its frame");
        let end = start
            .checked_add(pending.payload_len)
            .expect("TCP payload range overflow");
        assert!(end <= frame.len(), "TCP payload ends outside its frame");
        let kept_start = start
            .checked_add(pending.kept.start)
            .expect("TCP payload range overflow");
        let kept_end = start
            .checked_add(pending.kept.end)
            .expect("TCP payload range overflow");
        frame.narrow(kept_start..kept_end);
        self.rx_buffer.store.attach(frame);
    }

    /// Per segment; the truncation itself runs only for a FIN.
    #[inline]
    fn truncate_at_fin(&mut self, fin_offset: Option<usize>) {
        if let Some(offset) = fin_offset {
            self.rx_buffer.store.truncate_from(offset);
        }
    }

    pub(crate) fn process(
        &mut self,
        cx: &mut Context,
        ip_repr: &IpRepr,
        repr: &TcpRepr,
    ) -> (Option<(IpRepr, TcpRepr<'static>)>, Option<PendingRxCommit>) {
        let mut pending = None;
        let reply = self.process_inner(cx, ip_repr, repr, &mut pending);
        (reply, pending)
    }

    fn process_inner(
        &mut self,
        cx: &mut Context,
        ip_repr: &IpRepr,
        repr: &TcpRepr,
        pending: &mut Option<PendingRxCommit>,
    ) -> Option<(IpRepr, TcpRepr<'static>)> {
        debug_assert!(self.accepts(cx, ip_repr, repr));

        if repr.control == TcpControl::SynFin
            && !matches!(self.state, State::TimeWait | State::Established | State::FinWait1
                         | State::FinWait2 | State::CloseWait | State::Closing | State::LastAck)
        {
            return None;
        }

        if matches!(repr.control, TcpControl::Syn | TcpControl::SynFin) {
            if self.time_wait_accepts_syn(repr) {
                return Some(self.ack_reply(ip_repr, repr, None));
            }
            match self.state {
                State::TimeWait => {
                    if repr.ack_number.is_some() {
                        self.timer.set_for_close(cx.now());
                    }
                    return self.challenge_ack_reply(cx, ip_repr, repr);
                }
                State::Established | State::FinWait1 | State::FinWait2
                | State::CloseWait | State::Closing | State::LastAck => {
                    return self.challenge_ack_reply(cx, ip_repr, repr);
                }
                State::SynReceived if repr.ack_number.is_none()
                    && repr.seq_number + 1 == self.remote_seq_no => {
                    if self.challenge_ack_allowed(cx) {
                        self.remote_last_seq = self.local_seq_no;
                        self.rtte.on_retransmit();
                        self.timer.set_for_idle();
                    }
                    return None;
                }
                _ => {}
            }
        }

        let window_start = self.next_receive_seq();
        let window_end = if let Some(last_ack) = self.remote_last_ack {
            last_ack + (self.remote_last_win_bytes as usize)
        } else {
            window_start
        };
        let segment_start = repr.seq_number;
        let segment_end = repr.seq_number + repr.payload.len();

        if repr.control == TcpControl::Rst
            && matches!(self.state, State::SynReceived | State::Established | State::FinWait1
                        | State::FinWait2 | State::CloseWait | State::Closing | State::LastAck
                        | State::TimeWait)
        {
            // SYN-RECEIVED uses Linux tcp_in_window (tcp_minisocks.c:27-34), whose right
            // edge is exclusive. The six established-socket states use tcp_sequence
            // (tcp_input.c:4496-4504), which includes it via after().
            let window_update = self.remote_last_ack
                .map(|ack| ack + usize::from(self.remote_last_ack_is_marker))
                .unwrap_or(window_start);
            let segment_in_window = segment_end >= window_update
                && if self.state == State::SynReceived {
                    segment_start < window_end
                } else {
                    segment_start <= window_end
                };
            // Linux also accepts the peer's FIN sequence in these three states.
            let at_peer_fin = matches!(self.state, State::CloseWait | State::Closing | State::LastAck)
                && segment_start == window_start - 1;
            let at_sack_end = segment_in_window && self.state != State::TimeWait && self.remote_has_sack && {
                let mut highest_end = self.rx_buffer.store.out_of_order_ranges().last()
                    .map(|(_, right)| window_start + right);
                if let Some(fin_seq) = self.rx_fin_seq {
                    let fin_end = fin_seq + 1;
                    highest_end = Some(highest_end.map_or(fin_end, |end| end.max(fin_end)));
                }
                highest_end == Some(segment_start)
            };
            if segment_start == window_start || at_peer_fin || at_sack_end {
                tcp_trace!("received RST");
                if self.state == State::SynReceived && self.listen_endpoint.port != 0 {
                    self.relisten();
                } else {
                    // Linux does not reset a TIME-WAIT connection; our own close came first.
                    self.reset_by_peer = self.state != State::TimeWait;
                    self.set_state(State::Closed);
                    self.tuple = None;
                }
                return None;
            }
            if self.state == State::TimeWait {
                return None;
            }
            if segment_in_window {
                return self.challenge_ack_reply(cx, ip_repr, repr);
            }
            return None;
        }

        if self.state == State::TimeWait {
            if repr.payload.is_empty() && repr.control != TcpControl::Fin
                && repr.seq_number == window_start
            {
                self.timer.set_for_close(cx.now());
                return None;
            }
            if repr.ack_number.is_some() {
                self.timer.set_for_close(cx.now());
            }
            return self.out_of_window_reply(cx, ip_repr, repr);
        }

        // Consider how much the sequence number space differs from the transmit buffer space.
        let (sent_syn, sent_fin) = match self.state {
            // Linux tcp_check_req validates the handshake ACK before sequence.
            State::SynReceived if repr.control != TcpControl::Rst
                && repr.ack_number.is_some_and(|ack| ack != self.local_seq_no + 1) =>
            {
                net_debug!("unacceptable ACK in response to SYN|ACK");
                return Some(Self::rst_reply(ip_repr, repr));
            }
            // In SYN-SENT or SYN-RECEIVED, we've just sent a SYN.
            State::SynSent | State::SynReceived => (true, false),
            // In FIN-WAIT-1, LAST-ACK, or CLOSING, we've just sent a FIN.
            State::FinWait1 | State::LastAck | State::Closing => (false, true),
            // In all other states we've already got acknowledgements for
            // all of the control flags we sent.
            _ => (false, false),
        };
        if !matches!(self.state, State::Listen | State::SynSent) {
            if repr.ack_number.is_none() && repr.control != TcpControl::Rst {
                net_debug!("expecting an ACK");
                return None;
            }
            let segment_in_window = match (
                segment_start == segment_end,
                window_start == window_end,
            ) {
                (true, _) if segment_end == window_start - 1 => {
                    net_debug!(
                        "received a keep-alive or window probe packet, will send an ACK"
                    );
                    false
                }
                (true, true) => {
                    if window_start == segment_start {
                        true
                    } else {
                        net_debug!(
                            "zero-length segment not inside zero-length window, will send an ACK."
                        );
                        false
                    }
                }
                (true, false) => {
                    // Linux tcp_sequence accepts zero-length segments at the right edge.
                    if window_start <= segment_start && segment_start <= window_end {
                        true
                    } else {
                        net_debug!("zero-length segment not inside window, will send an ACK.");
                        false
                    }
                }
                (false, true) => {
                    net_debug!(
                        "non-zero-length segment with zero receive window, will only send an ACK"
                    );
                    false
                }
                (false, false) => {
                    if (window_start <= segment_start && segment_start < window_end)
                        || (window_start < segment_end && segment_end <= window_end)
                    {
                        true
                    } else {
                        net_debug!(
                            "segment not in receive window ({}..{} not intersecting {}..{}), will send challenge ACK",
                            segment_start,
                            segment_end,
                            window_start,
                            window_end
                        );
                        false
                    }
                }
            };

            if !segment_in_window && !(segment_start <= window_start && window_start < segment_end) {
                // Out-of-window RSTs are silently dropped, per RFC 9293
                // (3.10.7.4) and RFC 5961 (3.2): no reply is sent, and the
                // TIME-WAIT timer is not refreshed. RST senders don't
                // need a reply to make progress.
                if repr.control == TcpControl::Rst {
                    net_debug!("dropping out-of-window RST");
                    return None;
                }

                return self.out_of_window_reply(cx, ip_repr, repr);
            }
        }

        // Reject unacceptable acknowledgements.
        let mut old_ack = false;
        match (self.state, repr.control, repr.ack_number) {
            // An RST received in response to initial SYN is acceptable if it acknowledges
            // the initial SYN.
            (State::SynSent, TcpControl::Rst, None) => {
                net_debug!("unacceptable RST (expecting RST|ACK) in response to initial SYN");
                return None;
            }
            (State::SynSent, TcpControl::Rst, Some(ack_number)) => {
                if ack_number != self.local_seq_no + 1 {
                    net_debug!("unacceptable RST|ACK in response to initial SYN");
                    return None;
                }
            }
            // Any other RST need only have a valid sequence number.
            (_, TcpControl::Rst, _) => (),
            // The initial SYN cannot contain an acknowledgement.
            (State::Listen, _, None) => (),
            // This case is handled in `accepts()`.
            (State::Listen, _, Some(_)) => unreachable!(),
            // SYN|ACK in the SYN-SENT state must have the exact ACK number.
            (State::SynSent, TcpControl::Syn, Some(ack_number)) => {
                if ack_number != self.local_seq_no + 1 {
                    net_debug!("unacceptable SYN|ACK in response to initial SYN");
                    return Some(Self::rst_reply(ip_repr, repr));
                }
            }
            // TCP simultaneous open.
            // This is required by RFC 9293, which states "A TCP implementation MUST support
            // simultaneous open attempts (MUST-10)."
            (State::SynSent, TcpControl::Syn, None) => (),
            // ACKs in the SYN-SENT state are invalid.
            (State::SynSent, TcpControl::None, Some(ack_number)) => {
                // If the sequence number matches, ignore it instead of RSTing.
                // I'm not sure why, I think it may be a workaround for broken TCP
                // servers, or a defense against reordering. Either way, if Linux
                // does it, we do too.
                if ack_number == self.local_seq_no + 1 {
                    net_debug!(
                        "expecting a SYN|ACK, received an ACK with the right ack_number, ignoring."
                    );
                    return None;
                }

                net_debug!(
                    "expecting a SYN|ACK, received an ACK with the wrong ack_number, sending RST."
                );
                return Some(Self::rst_reply(ip_repr, repr));
            }
            // Anything else in the SYN-SENT state is invalid.
            (State::SynSent, _, _) => {
                net_debug!("expecting a SYN|ACK");
                return None;
            }
            // Every packet after the initial SYN must be an acknowledgement.
            (_, _, None) => {
                net_debug!("expecting an ACK");
                return None;
            }
            // SYN-RECEIVED ACKs were checked before receive-window validation.
            (State::SynReceived, _, Some(_)) => (),
            // ACKs must not pass the highest sequence number sent, zero window probe
            // byte included. Old ACKs still carry valid payload (Linux tcp_ack old_ack).
            (_, _, Some(ack_number)) => {
                // Acceptable ACK range (both inclusive)
                let mut ack_min = self.local_seq_no;
                let ack_max = self.remote_max_seq;

                // If we have sent a SYN, it MUST be acknowledged.
                if sent_syn {
                    ack_min += 1;
                }

                if ack_number < ack_min {
                    let max_window = (self.max_snd_wnd as u64).min(self.bytes_acked) as usize;
                    if ack_number < self.local_seq_no - max_window {
                        return self.challenge_ack_reply(cx, ip_repr, repr);
                    }
                    net_debug!(
                        "duplicate ACK ({} not in {}...{})",
                        ack_number,
                        ack_min,
                        ack_max
                    );
                    old_ack = true;
                } else if ack_number > ack_max {
                    net_debug!(
                        "unacceptable ACK ({} not in {}...{})",
                        ack_number,
                        ack_min,
                        ack_max
                    );
                    return self.challenge_ack_reply(cx, ip_repr, repr);
                }
            }
        }

        if self.orphaned && matches!(self.state, State::FinWait1 | State::FinWait2)
            && ((!repr.payload.is_empty() && segment_end > window_start)
                || (repr.control == TcpControl::Fin && segment_start > window_start))
        {
            let reply = Self::rst_reply(ip_repr, repr);
            self.reset();
            return Some(reply);
        }

        let (mut payload, payload_offset) = match self.state {
            // In LISTEN and SYN-SENT states, we have not yet synchronized with the remote end.
            State::Listen | State::SynSent => (&[][..], 0),
            _ => {
                let overlap_start = window_start.max(segment_start);
                let mut overlap_end = window_end.min(segment_end);
                if overlap_end < segment_end && segment_start <= window_start {
                    overlap_end = segment_end;
                }

                // the checks done above imply this.
                debug_assert!(overlap_start <= overlap_end);

                self.set_local_rx_last_seq(Some(repr.seq_number));

                (
                    &repr.payload[overlap_start - segment_start..overlap_end - segment_start],
                    overlap_start - window_start,
                )
            }
        };

        // Compute the amount of acknowledged octets, removing the SYN and FIN bits
        // from the sequence space.
        let mut ack_len = 0;
        let mut ack_of_fin = false;
        let mut ack_all = false;
        if !old_ack && repr.control != TcpControl::Rst
            && let Some(ack_number) = repr.ack_number
        {
            // Sequence number corresponding to the first byte in `tx_buffer`.
            // This normally equals `local_seq_no`, but is 1 higher if we have sent a SYN,
            // as the SYN occupies 1 sequence number "before" the data.
            let tx_buffer_start_seq = self.local_seq_no + (sent_syn as usize);

            if ack_number >= tx_buffer_start_seq {
                ack_len = ack_number - tx_buffer_start_seq;

                // We could've sent data before the FIN, so only remove FIN from the sequence
                // space if all of that data is acknowledged.
                if sent_fin && self.tx_queue.len() + 1 == ack_len {
                    ack_len -= 1;
                    tcp_trace!("received ACK of FIN");
                    ack_of_fin = true;
                }

                // An ACK that advances nothing acknowledges nothing: with no data sent yet,
                // it must not cancel the retry armed after a failed emission.
                ack_all = self.local_seq_no < ack_number && self.remote_max_seq <= ack_number;
            }
        }

        // Disregard control flags we don't care about or shouldn't act on yet.
        let mut control = repr.control;
        control = control.quash_psh();
        let mut out_of_order_fin = false;
        let previous_fin_seq = self.rx_fin_seq;

        if self.rx_fin_received
            || matches!(self.state, State::CloseWait | State::Closing | State::LastAck | State::TimeWait)
        {
            payload = &[];
            if control == TcpControl::Fin {
                control = TcpControl::None;
            }
        } else if control == TcpControl::Fin {
            // In-order data past the advertised edge is accepted (see the overlap above), so its
            // FIN is too; only an out-of-order FIN must fit the window.
            if segment_end > window_end && window_start < segment_start {
                control = TcpControl::None;
            } else if matches!(self.state, State::SynReceived | State::Established | State::FinWait1 | State::FinWait2) {
                if window_start < segment_start {
                    out_of_order_fin = true;
                    control = TcpControl::None;
                    let covered = self.rx_buffer.store.out_of_order_ranges().any(|(left, right)|
                        window_start + left <= segment_start && segment_end + 1 <= window_start + right);
                    if covered {
                        payload = &[];
                    } else {
                        self.rx_fin_seq = Some(self.rx_fin_seq.map_or(segment_end, |seq| seq.min(segment_end)));
                    }
                } else {
                    self.rx_fin_seq = None;
                }
            }
        }

        if let Some(fin_seq) = self.rx_fin_seq {
            let payload_start = window_start + payload_offset;
            let before_fin = if payload_start < fin_seq { fin_seq - payload_start } else { 0 };
            payload = &payload[..payload.len().min(before_fin)];
        }

        let offset = self
            .rx_buffer
            .store
            .in_order_len()
            .checked_add(payload_offset)
            .expect("TCP receive offset overflow");
        // Each out-of-order view pins one frame of the shared RX pool; past the cap a socket
        // takes no new out-of-order view, and the peer resends the data once the gap fills.
        // A duplicate of held data stays a duplicate.
        let decision = (!payload.is_empty()).then(|| {
            match self.rx_buffer.store.decide(offset, payload.len()) {
                Decision::New(_)
                    if payload_offset != 0
                        && self.rx_buffer.store.out_of_order_views() >= MAX_OUT_OF_ORDER_VIEWS =>
                {
                    Decision::Refused
                }
                decision => decision,
            }
        });
        let refused = matches!(decision, Some(Decision::Refused));
        if refused {
            // A statistic the peer can drive; it must never panic the stack.
            self.rx_refused_segments = self.rx_refused_segments.saturating_add(1);
            payload = &[];
            if control == TcpControl::Fin {
                control = TcpControl::None;
            }
            self.rx_fin_seq = previous_fin_seq;
            out_of_order_fin = false;
        }
        let mut fin_offset = None;

        // Validate and update the state.
        match (self.state, control) {
            // RSTs are not accepted in the LISTEN state.
            (State::Listen, TcpControl::Rst) => return None,

            // RSTs in any other state close the socket.
            (_, TcpControl::Rst) => {
                tcp_trace!("received RST");
                self.reset_by_peer = self.state != State::TimeWait;
                self.set_state(State::Closed);
                self.tuple = None;
                return None;
            }

            // SYN packets in the LISTEN state change it to SYN-RECEIVED.
            (State::Listen, TcpControl::Syn) => {
                tcp_trace!("received SYN");
                if let Some(max_seg_size) = repr.max_seg_size {
                    // Treat a zero MSS as if the option were absent, like Linux does.
                    if max_seg_size != 0 {
                        self.remote_mss = u16::try_from((max_seg_size as usize).max(MIN_REMOTE_MSS))
                            .expect("peer MSS clamped to minimum exceeds u16");
                    }
                }

                let tuple = Tuple {
                    local: IpEndpoint::new(ip_repr.dst_addr(), repr.dst_port),
                    remote: IpEndpoint::new(ip_repr.src_addr(), repr.src_port),
                };
                self.tuple = Some(tuple);
                self.local_seq_no = Self::random_seq_no(cx, tuple);
                self.remote_seq_no = repr.seq_number + 1;
                self.remote_win_seq = repr.seq_number;
                self.remote_last_seq = self.local_seq_no;
                self.remote_max_seq = self.local_seq_no;
                self.remote_has_sack = repr.sack_permitted;
                self.remote_win_scale = repr.window_scale;
                // Remote doesn't support window scaling, don't do it.
                if self.remote_win_scale.is_none() {
                    self.remote_win_shift = 0;
                }
                self.set_connection_mss_cap(cx, ip_repr.src_addr());
                self.congestion_controller.set_mss(self.effective_mss(cx));
                self.congestion_controller.set_initial_window(self.initial_window);
                // Initialize the SYN window without adding it to the ACK-age bound.
                self.remote_win_len = u32::from(repr.window_len);
                self.congestion_controller.set_remote_window(self.remote_win_len as usize);
                self.rcv_mss = self.local_mss(cx)
                    .min(self.effective_mss(cx))
                    .min(self.recv_window() / 2)
                    .min(DEFAULT_MSS)
                    .max(88);
                self.set_state(State::SynReceived);
                self.timer.set_for_idle();
            }

            // ACK packets in the SYN-RECEIVED state change it to ESTABLISHED.
            (State::SynReceived, TcpControl::None) => {
                self.congestion_controller.on_handshake(cx.now(), self.initial_window);
                self.set_state(State::Established);
            }

            // FIN packets in the SYN-RECEIVED state change it to CLOSE-WAIT.
            // It's not obvious from RFC 793 that this is permitted, but
            // 7th and 8th steps in the "SEGMENT ARRIVES" event describe this behavior.
            (State::SynReceived, TcpControl::Fin) => {
                self.congestion_controller.on_handshake(cx.now(), self.initial_window);
                fin_offset = Some(self.rx_buffer.store.in_order_len() + (segment_end - window_start));
                self.receive_fin(cx, ack_of_fin);
            }

            // SYN|ACK packets in the SYN-SENT state change it to ESTABLISHED.
            // SYN packets in the SYN-SENT state change it to SYN-RECEIVED.
            (State::SynSent, TcpControl::Syn) => {
                if repr.ack_number.is_some() {
                    tcp_trace!("received SYN|ACK");
                } else {
                    tcp_trace!("received SYN");
                }
                if let Some(max_seg_size) = repr.max_seg_size {
                    // Treat a zero MSS as if the option were absent, like Linux does.
                    if max_seg_size != 0 {
                        self.remote_mss = u16::try_from((max_seg_size as usize).max(MIN_REMOTE_MSS))
                            .expect("peer MSS clamped to minimum exceeds u16");
                    }
                }

                self.remote_seq_no = repr.seq_number + 1;
                self.remote_win_seq = repr.seq_number;
                self.remote_last_seq = self.local_seq_no + 1;
                self.remote_max_seq = self.local_seq_no + 1;
                self.remote_last_ack = Some(repr.seq_number);
                self.remote_last_ack_is_marker = true;
                self.remote_has_sack = repr.sack_permitted;
                self.remote_win_scale = repr.window_scale;
                // Remote doesn't support window scaling, don't do it.
                if self.remote_win_scale.is_none() {
                    self.remote_win_shift = 0;
                }
                self.congestion_controller.set_mss(self.effective_mss(cx));
                self.rcv_mss = self.local_mss(cx)
                    .min(self.effective_mss(cx))
                    .min(self.recv_window() / 2)
                    .min(DEFAULT_MSS)
                    .max(88);

                if repr.ack_number.is_some() {
                    self.congestion_controller.on_handshake(cx.now(), self.initial_window);
                    self.set_state(State::Established);
                } else {
                    self.set_state(State::SynReceived);
                }
            }

            (State::Established, TcpControl::None) => {}

            // FIN packets in ESTABLISHED state indicate the remote side has closed.
            (State::Established, TcpControl::Fin) => {
                fin_offset = Some(self.rx_buffer.store.in_order_len() + (segment_end - window_start));
                self.receive_fin(cx, ack_of_fin);
            }

            // ACK packets in FIN-WAIT-1 state change it to FIN-WAIT-2, if we've already
            // sent everything in the transmit buffer. If not, they reset the retransmit timer.
            (State::FinWait1, TcpControl::None) => {
                if ack_of_fin {
                    self.set_state(State::FinWait2);
                    if self.orphaned {
                        self.timer.set_for_orphan_fin_wait_2(cx.now());
                    }
                }
            }

            // FIN packets in FIN-WAIT-1 state change it to CLOSING, or to TIME-WAIT
            // if they also acknowledge our FIN.
            (State::FinWait1, TcpControl::Fin) => {
                fin_offset = Some(self.rx_buffer.store.in_order_len() + (segment_end - window_start));
                self.receive_fin(cx, ack_of_fin);
            }

            (State::FinWait2, TcpControl::None) => {}

            // FIN packets in FIN-WAIT-2 state change it to TIME-WAIT.
            (State::FinWait2, TcpControl::Fin) => {
                fin_offset = Some(self.rx_buffer.store.in_order_len() + (segment_end - window_start));
                self.receive_fin(cx, ack_of_fin);
            }

            // ACK packets in CLOSING state change it to TIME-WAIT.
            (State::Closing, TcpControl::None) => {
                if ack_of_fin {
                    self.set_state(State::TimeWait);
                    self.timer.set_for_close(cx.now());
                }
            }

            (State::CloseWait, TcpControl::None) => {}

            // ACK packets in LAST-ACK state change it to CLOSED.
            (State::LastAck, TcpControl::None) => {
                if ack_of_fin {
                    // Clear the remote endpoint, or we'll send an RST there.
                    self.set_state(State::Closed);
                    self.tuple = None;
                }
            }

            _ => {
                net_debug!("unexpected packet {}", repr);
                return None;
            }
        }

        // RFC 1323: The window field (SEG.WND) in the header of every incoming segment, with the
        // exception of SYN segments, is left-shifted by Snd.Wind.Scale bits before updating SND.WND.
        let scale = match repr.control {
            TcpControl::Syn => 0,
            _ => self.remote_win_scale.unwrap_or(0),
        };
        let new_remote_win_len = u32::from(repr.window_len) << (scale as usize);
        let mut is_window_update = false;
        if !old_ack
            && (repr.ack_number.is_some_and(|ack_number| ack_number > self.local_seq_no)
                || repr.seq_number > self.remote_win_seq
                || (repr.seq_number == self.remote_win_seq
                    && (new_remote_win_len > self.remote_win_len || new_remote_win_len == 0)))
        {
            is_window_update = new_remote_win_len != self.remote_win_len;
            if self.remote_win_len == 0 && new_remote_win_len != 0 {
                self.rto_backoff = 0;
            }
            self.remote_win_len = new_remote_win_len;
            self.max_snd_wnd = self.max_snd_wnd.max(new_remote_win_len);
            self.remote_win_seq = repr.seq_number;

            self.congestion_controller
                .set_remote_window(new_remote_win_len as usize);
        }

        if ack_len > 0 {
            // Dequeue acknowledged octets.
            debug_assert!(self.tx_queue.len() >= ack_len);
            tcp_trace!(
                "tx buffer: dequeueing {} octets (now {})",
                ack_len,
                self.tx_queue.len() - ack_len
            );
            self.tx_queue.ack(ack_len);
        }

        if !old_ack && let Some(ack_number) = repr.ack_number {

            match self.local_rx_last_ack() {
                // Duplicate ACK if payload empty and ACK doesn't move send window ->
                // Increment duplicate ACK count, notify congestion controller and
                // set for retransmit if we just received the third duplicate ACK
                Some(last_rx_ack)
                    if repr.payload.is_empty()
                        && last_rx_ack == ack_number
                        && ack_number < self.remote_last_seq
                        && !is_window_update =>
                {
                    // Increment duplicate ACK count
                    self.local_rx_dup_acks = self.local_rx_dup_acks.saturating_add(1);

                    net_debug!(
                        "received duplicate ACK for seq {} (duplicate nr {}{})",
                        ack_number,
                        self.local_rx_dup_acks,
                        if self.local_rx_dup_acks == u8::MAX {
                            "+"
                        } else {
                            ""
                        }
                    );

                    if self.local_rx_dup_acks == 3 && self.recover().is_none() {
                        self.timer.set_for_fast_retransmit();
                        net_debug!("started fast retransmit");
                    }

                    // Notify of duplicate ACK
                    let in_flight = self.flight_size();
                    let smss = self.effective_mss(cx);
                    self.congestion_controller
                        .on_dup_ack(cx.now(), smss, in_flight);
                }

                // No duplicate ACK means we reset the duplicate ACK count
                // and notify the congestion controller of the fresh ACK
                _ => {
                    if self.local_rx_dup_acks > 0 {
                        self.local_rx_dup_acks = 0;
                        net_debug!("reset duplicate ACK count");
                    }
                    self.set_local_rx_last_ack(Some(ack_number));

                    // Notify of fresh ACK
                    self.rtte.on_ack(cx.now(), ack_number);
                    let new_flight_size = self.flight_size().saturating_sub(ack_len);
                    self.congestion_controller.on_ack(
                        cx.now(),
                        ack_len,
                        new_flight_size,
                        &self.rtte,
                    );
                }
            };

            // We've processed everything in the incoming segment, so advance the local
            // sequence number past it.
            let acked = ack_number - self.local_seq_no
                - usize::from(sent_syn && self.listen_endpoint.port != 0);
            self.bytes_acked = self.bytes_acked.checked_add(acked as u64)
                .expect("acknowledged byte count overflow");
            if ack_number > self.local_seq_no {
                self.rto_backoff = 0;
                self.in_rto_loss_episode = false;
                self.pending_fast_retransmit = self.recover().is_some_and(|recover| ack_number < recover);
            }
            if self.recover().is_some_and(|recover| ack_number >= recover) {
                self.set_recover(None);
            }
            self.local_seq_no = ack_number;

            // During retransmission, if an earlier segment got lost but later was
            // successfully received, self.local_seq_no can move past self.remote_last_seq.
            // Do not attempt to retransmit the latter segments; not only this is pointless
            // in theory but also impossible in practice, since they have been already
            // deallocated from the buffer.
            if self.remote_last_seq < self.local_seq_no {
                self.remote_last_seq = self.local_seq_no
            }
            // An acceptable ACK may cover sequence space never sent: ISN + 1 in
            // SYN-RECEIVED if the SYN|ACK was not emitted. Keep SND.UNA at or below
            // the highest sequence number sent.
            if self.remote_max_seq < self.local_seq_no {
                self.remote_max_seq = self.local_seq_no
            }
        }

        // update timers.
        match self.timer {
            Timer::Retransmit { .. } | Timer::FastRetransmit => {
                if ack_all {
                    // RFC 6298: (5.2) ACK of all outstanding data turn off the retransmit timer.
                    self.timer.set_for_idle();
                } else if ack_len > 0 {
                    // (5.3) ACK of new data in ESTABLISHED state restart the retransmit timer.
                    let rto = self.retransmission_timeout();
                    self.timer.set_for_retransmit(cx.now(), rto);
                }
            }
            Timer::Idle if !old_ack && self.local_seq_no < self.remote_max_seq => {
                let rto = self.retransmission_timeout();
                self.timer.set_for_retransmit(cx.now(), rto);
            }
            _ => {}
        }

        // start/stop the Zero Window Probe timer.
        if self.remote_win_len == 0
            && !self.tx_queue.is_empty()
            && (self.timer.is_idle() || ack_len > 0)
        {
            let delay = self.retransmission_timeout();
            tcp_trace!("starting zero-window-probe timer for t+{}", delay);
            self.timer.set_for_zero_window_probe(cx.now(), delay);
        }
        if self.remote_win_len != 0 && self.timer.is_zero_window_probe() {
            tcp_trace!("stopping zero-window-probe timer");
            if self.local_seq_no < self.remote_max_seq {
                let rto = self.retransmission_timeout();
                self.timer.set_for_retransmit(cx.now(), rto);
            } else {
                self.timer.set_for_idle();
            }
        }

        let payload_len = payload.len();
        if payload_len == 0 {
            self.truncate_at_fin(fin_offset);
            return if refused || out_of_order_fin {
                Some(self.ack_reply(ip_repr, repr, None))
            } else {
                None
            };
        }

        let out_of_order_was_empty = fin_offset.is_some()
            || (self.rx_buffer.store.out_of_order_span() == 0 && self.rx_fin_seq.is_none());
        let in_order_len = self.rx_buffer.store.in_order_len();

        // Receive MSS estimate, before the delayed-ACK decision below uses it.
        if repr.payload.len() > self.rcv_mss
            && segment_start <= window_start
            && window_start < segment_end
        {
            self.rcv_mss = repr.payload.len().min(self.local_mss(cx)).max(self.rcv_mss);
        }

        let mut dsack = None;
        match decision {
            Some(decision @ Decision::New(_)) => {
                let kept = decision.kept().unwrap();
                self.rx_buffer.store.place(offset, decision);
                *pending = Some(PendingRxCommit {
                    kept: kept.start.checked_sub(offset).unwrap()
                        ..kept.end.checked_sub(offset).unwrap(),
                    payload_start: payload.as_ptr() as usize,
                    payload_len,
                });
            }
            Some(Decision::Duplicate(_)) => {
                // Every byte is already held out of order: D-SACK it (RFC 2883).
                let start = window_start + payload_offset;
                dsack = Some((start, start + payload_len));
            }
            Some(Decision::Refused) | None => {}
        }

        let mut contig_len = self.rx_buffer.store.in_order_len()
            .checked_sub(in_order_len)
            .expect("in-order bytes decreased during placement");
        if let Some(fin_seq) = self.rx_fin_seq {
            contig_len = contig_len.min(fin_seq - window_start);
        }

        if self.rx_fin_seq == Some(window_start + contig_len) {
            fin_offset = Some(in_order_len + contig_len);
            self.receive_fin(cx, ack_of_fin);
        }
        self.truncate_at_fin(fin_offset);

        // Handle delayed acks
        if let Some(ack_delay) = self.ack_delay()
            && self.ack_to_transmit()
        {
            self.set_ack_delay_timer(match self.ack_delay_timer() {
                AckDelayTimer::Idle => {
                    tcp_trace!("starting delayed ack timer");
                    AckDelayTimer::Waiting(cx.now() + ack_delay)
                }
                AckDelayTimer::Waiting(_) if self.immediate_ack_to_transmit() => {
                    tcp_trace!("delayed ack timer already started, forcing expiry");
                    AckDelayTimer::Immediate
                }
                timer @ AckDelayTimer::Waiting(_) => {
                    tcp_trace!("waiting until delayed ack timer expires");
                    timer
                }
                AckDelayTimer::Immediate => {
                    tcp_trace!("delayed ack timer already force-expired");
                    AckDelayTimer::Immediate
                }
            });
        }

        // Per RFC 5681, we should send an immediate ACK when either:
        //  1) an out-of-order segment is received, or
        //  2) a segment arrives that fills in all or part of a gap in sequence space.
        if self.rx_buffer.store.out_of_order_span() != 0 || !out_of_order_was_empty {
            // Note that we change the transmitter state here.
            // This is fine because smoltcp assumes that it can always transmit zero or one
            // packets for every packet it receives.
            tcp_trace!("ACKing incoming segment");
            Some(self.ack_reply(ip_repr, repr, dsack))
        } else {
            None
        }
    }

    fn seq_to_transmit(&self) -> bool {
        // Fast retransmits should always send, even if later congestion checks would disallow
        if self.pending_fast_retransmit {
            return true;
        }

        // Have we sent data that hasn't been ACKed yet?
        let data_in_flight = self.remote_last_seq != self.local_seq_no;

        // If we want to send a SYN and we haven't done so, do it!
        if matches!(self.state, State::SynSent | State::SynReceived) && !data_in_flight {
            return true;
        }

        // max sequence number we can send.
        let max_send_seq =
            self.local_seq_no + core::cmp::min(self.remote_win_len as usize, self.tx_queue.len());

        // Max amount of octets we can send.
        let capped_send_seq = if max_send_seq >= self.remote_last_seq {
            max_send_seq - self.remote_last_seq
        } else {
            0
        };

        // compare max bytes allowed by cwnd with max bytes allowed by remote
        let max_send = capped_send_seq.min(self.cwnd_remaining());

        // Can we send at least 1 octet?
        let can_send = max_send != 0;

        // Do we have to send a FIN?
        let want_fin = match self.state {
            State::FinWait1 => true,
            State::Closing => true,
            State::LastAck => true,
            _ => false,
        };

        // Can we actually send the FIN? We can send it if:
        // 1. We have unsent data that fits in the remote window.
        // 2. We have no unsent data.
        // This condition matches only if #2, because #1 is already covered by can_data and we're ORing them.
        let can_fin = want_fin && self.remote_last_seq == self.local_seq_no + self.tx_queue.len();

        can_send || can_fin
    }

    fn delayed_ack_expired(&self, timestamp: Instant) -> bool {
        match self.ack_delay_timer() {
            AckDelayTimer::Idle => true,
            AckDelayTimer::Waiting(t) => t <= timestamp,
            AckDelayTimer::Immediate => true,
        }
    }

    fn ack_to_transmit(&self) -> bool {
        if let Some(remote_last_ack) = self.remote_last_ack {
            remote_last_ack < self.next_receive_seq()
        } else {
            false
        }
    }

    /// Return whether to send ACK immediately due to the amount of unacknowledged data.
    ///
    /// RFC 9293 states "An ACK SHOULD be generated for at least every second full-sized segment or
    /// 2*RMSS bytes of new data (where RMSS is the MSS specified by the TCP endpoint receiving the
    /// segments to be acknowledged, or the default value if not specified) (SHLD-19)."
    ///
    /// Note that the RFC above only says "at least 2*RMSS bytes", which is not a hard requirement.
    /// In practice, we follow the Linux kernel's empirical value of sending an ACK for every RMSS
    /// byte of new data, with RMSS its receive MSS estimate (`rcv_mss`). For details, see
    /// <https://elixir.bootlin.com/linux/v6.11.4/source/net/ipv4/tcp_input.c#L5747>.
    fn immediate_ack_to_transmit(&self) -> bool {
        if let Some(remote_last_ack) = self.remote_last_ack {
            remote_last_ack + self.rcv_mss
                < self.next_receive_seq()
        } else {
            false
        }
    }

    /// Return whether we should send ACK immediately due to significant window updates.
    ///
    /// ACKs with significant window updates should be sent immediately to let the sender know that
    /// more data can be sent. According to the Linux kernel implementation, "significant" means
    /// doubling the receive window. The Linux kernel implementation can be found at
    /// <https://elixir.bootlin.com/linux/v6.9.9/source/net/ipv4/tcp.c#L1472>.
    fn window_to_update(&self) -> bool {
        match self.state {
            State::Established | State::FinWait1 | State::FinWait2 => {
                let Some(last_win) = self.last_scaled_window() else {
                    return false;
                };
                // A byte window below twice the last one cannot be a doubling.
                if (self.rx_buffer.capacity >> self.remote_win_shift) / 2 < usize::from(last_win) {
                    return false;
                }
                let new_win = self.scaled_window_with_last(Some(last_win));
                new_win > 0 && new_win / 2 >= last_win
            }
            _ => false,
        }
    }

    pub(crate) fn dispatch<F, E>(&mut self, cx: &mut Context, emit: F) -> Result<(), E>
    where
        F: FnOnce(
            &mut Context,
            PacketMeta,
            (IpRepr, TcpRepr<'_>, Option<OwnedFrame>),
        ) -> (Result<(), E>, Option<ImmutableFrame>),
    {
        if self.tuple.is_none() {
            return Ok(());
        }

        // NOTE(unwrap): we check tuple is not None above.
        let tuple = self.tuple.unwrap();

        if self.timer.should_close(cx.now()) {
            tcp_trace!("close timer expired");
            if self.state == State::TimeWait {
                self.finish_time_wait();
            } else {
                self.reset();
            }
            return Ok(());
        }

        if self.remote_win_len == 0 && !self.tx_queue.is_empty() && self.timer.is_idle() {
            let delay = self.retransmission_timeout();
            tcp_trace!("starting zero-window-probe timer for t+{}", delay);
            self.timer.set_for_zero_window_probe(cx.now(), delay);
        }

        // Check if any state needs to be changed because of a timer.
        if self.timer.should_retransmit(cx.now()) {
            if let Timer::Retransmit { .. } = self.timer {
                if (self.orphaned || self.retry_limited) && self.rto_backoff >= ORPHAN_RETRIES {
                    self.reset();
                    return Ok(());
                }
                if self.state == State::SynReceived
                    && self.listen_endpoint.port != 0
                    && self.rto_backoff >= SYNACK_RETRIES
                {
                    tcp_trace!("passive open given up after {} SYN-ACK retransmissions", SYNACK_RETRIES);
                    self.relisten();
                    return Ok(());
                }
                // If a retransmit timer expired, we should resend data starting at the last ACK.
                net_debug!("retransmitting after rto");

                // Inform the congestion controller that we're retransmitting and should enter the slow start state
                let in_flight = self.flight_size();
                self.congestion_controller.on_rto(cx.now(), in_flight);
                self.set_recover(None);
                self.pending_fast_retransmit = false;
                if !self.in_rto_loss_episode {
                    self.loss_events = self.loss_events.checked_add(1).expect("loss event count overflow");
                    self.in_rto_loss_episode = true;
                }

                // Rewind "last sequence number sent", as if we never
                // had sent them. This will cause all data in the queue
                // to be sent again.
                self.remote_last_seq = self.local_seq_no;

                self.rto_backoff = self
                    .rto_backoff
                    .checked_add(1)
                    .expect("RTO backoff overflow");
            } else {
                // If a fast rentrasmit timer expired, we should resend only the earliest unAcked segment
                net_debug!("retransmitting for fast-retransmit");

                // Inform the congestion controller that we're doing a fast retransmit and should enter the fast recovery state
                let in_flight = self.flight_size();
                self.congestion_controller.on_loss(cx.now(), in_flight);
                self.set_recover(Some(self.remote_max_seq));
                self.loss_events = self.loss_events.checked_add(1).expect("loss event count overflow");

                self.pending_fast_retransmit = true;
            }

            // Clear the expired retransmit timer. With a closed window, keep
            // probing so a lost window update cannot stall queued data.
            if matches!(self.timer, Timer::Retransmit { .. })
                && self.remote_win_len == 0 && !self.tx_queue.is_empty()
            {
                self.timer = Timer::ZeroWindowProbe {
                    expires_at: cx.now(),
                    backoff_applied: true,
                };
            } else {
                self.timer.set_for_idle();
            }

            // Inform RTTE, so that it can avoid bogus measurements.
            self.rtte.on_retransmit();
        }

        if let Timer::ZeroWindowProbe { expires_at, backoff_applied } = &mut self.timer
            && cx.now() >= *expires_at && !*backoff_applied
        {
            if (self.orphaned || self.retry_limited) && self.rto_backoff >= ORPHAN_RETRIES {
                self.reset();
                return Ok(());
            }
            self.rto_backoff = self.rto_backoff.checked_add(1)
                .expect("RTO backoff overflow");
            *backoff_applied = true;
        }

        // Decide whether we're sending a packet.
        if self.seq_to_transmit() {
            // If we have data to transmit and it fits into partner's window, do it.
            tcp_trace!("outgoing segment will send data or flags");
        } else if self.ack_to_transmit() && self.delayed_ack_expired(cx.now()) {
            // If we have data to acknowledge, do it.
            tcp_trace!("outgoing segment will acknowledge");
        } else if self.window_to_update() {
            // If we have window length increase to advertise, do it.
            tcp_trace!("outgoing segment will update window");
        } else if self.state == State::Closed {
            // If we need to abort the connection, do it.
            tcp_trace!("outgoing segment will abort connection");
        } else if self.timer.should_zero_window_probe(cx.now()) {
            tcp_trace!("sending zero-window probe");
        } else {
            return Ok(());
        }

        // Construct the lowered IP representation.
        // We might need this to calculate the MSS, so do it early.
        let mut ip_repr = IpRepr::new(
            tuple.local.addr,
            tuple.remote.addr,
            IpProtocol::Tcp,
            0,
            self.hop_limit.map(core::num::NonZeroU8::get).unwrap_or(64),
        );

        // Construct the basic TCP representation, an empty ACK packet.
        // We'll adjust this to be more specific as needed.
        let mut repr = TcpRepr {
            src_port: tuple.local.port,
            dst_port: tuple.remote.port,
            control: TcpControl::None,
            seq_number: self.remote_last_seq,
            ack_number: Some(self.next_receive_seq()),
            window_len: self.scaled_window(),
            window_scale: None,
            max_seg_size: None,
            sack_permitted: false,
            sack_ranges: [None, None, None],
            timestamp: None,
            payload: &[],
        };

        let mut is_zero_window_probe = false;
        let mut is_fast_retransmit = false;
        let mut payload_len = 0usize;
        let mut whole_frame = None;
        let mut coalesced_payload = Vec::new();

        let packet_meta = PacketMeta::default();

        match self.state {
            // We transmit an RST in the CLOSED state. If we ended up in the CLOSED state
            // with a specified endpoint, it means that the socket was aborted.
            State::Closed => {
                repr.control = TcpControl::Rst;
                // The highest sequence number sent: remote_last_seq can be below the
                // remote's RCV.NXT after a retransmission timeout. Linux uses
                // tcp_acceptable_seq; its window clamp is skipped because before
                // synchronization (an abort in SYN-SENT) the send window is unknown (0)
                // and would pull the RST below the remote's RCV.NXT.
                repr.seq_number = self.remote_max_seq;
            }

            // We never transmit anything in the LISTEN state.
            State::Listen => return Ok(()),

            // We transmit a SYN in the SYN-SENT state.
            // We transmit a SYN|ACK in the SYN-RECEIVED state.
            State::SynSent | State::SynReceived => {
                repr.control = TcpControl::Syn;
                repr.seq_number = self.local_seq_no;
                // window len must NOT be scaled in SYNs.
                repr.window_len = u16::try_from(self.recv_window()).unwrap_or(u16::MAX);
                if self.state == State::SynSent {
                    repr.ack_number = None;
                    repr.window_scale = Some(self.remote_win_shift);
                    repr.sack_permitted = true;
                } else {
                    repr.sack_permitted = self.remote_has_sack;
                    repr.window_scale = self.remote_win_scale.map(|_| self.remote_win_shift);
                }
            }

            // We transmit data in all states where we may have data in the buffer,
            // or the transmit half of the connection is still open.
            State::Established
            | State::FinWait1
            | State::Closing
            | State::CloseWait
            | State::LastAck => {
                // Extract as much data as the remote side can receive in this packet
                // from the transmit buffer.

                // Maximum size we're allowed to send. This can be limited by 4 factors:
                // 1. remote window
                // 2. MSS the remote is willing to accept, probably determined by their MTU
                // 3. MSS we can send, determined by our MTU.
                // 4. Our congestion window
                let effective_mss = self.effective_mss(cx);

                let offset = if self.pending_fast_retransmit {
                    let size = effective_mss.min(self.tx_queue.len());
                    repr.seq_number = self.local_seq_no;
                    if self.tx_queue.segment_spans_frames(0, size) {
                        coalesced_payload = core::mem::take(&mut cx.tx_scratch);
                        self.tx_queue.copy_segment(0, size, &mut coalesced_payload);
                        repr.payload = &coalesced_payload;
                        payload_len = size;
                    } else if let Some((index, frame)) = self.tx_queue.take_whole(0, size) {
                        payload_len = frame.len();
                        whole_frame = Some((index, frame));
                    } else if let Seg::Cut(bytes) = self.tx_queue.segment(0, size) {
                        repr.payload = bytes;
                        payload_len = bytes.len();
                    }

                    is_fast_retransmit = true;

                    0
                } else {
                    // Right edge of window, ie the max sequence number we're allowed to send.
                    let win_right_edge = self.local_seq_no + self.remote_win_len as usize;

                    // Max amount of octets we're allowed to send according to the remote window.
                    let mut win_limit = if win_right_edge >= self.remote_last_seq {
                        win_right_edge - self.remote_last_seq
                    } else {
                        // This can happen if we've sent some data and later the remote side
                        // has shrunk its window so that data is no longer inside the window.
                        // This should be very rare and is strongly discouraged by the RFCs,
                        // but it does happen in practice.
                        // http://www.tcpipguide.com/free/t_TCPWindowManagementIssues.htm
                        0
                    };

                    // To send a zero-window-probe, force the window limit to at least 1 byte.
                    if win_limit == 0 && self.timer.should_zero_window_probe(cx.now()) {
                        win_limit = 1;
                        is_zero_window_probe = true;
                    }

                    // Maximum size we're allowed to send. This can be limited by 4 factors:
                    // 1. remote window
                    // 2. congestion window
                    // 3. MSS the remote is willing to accept, probably determined by their MTU
                    // 4. MSS we can send, determined by our MTU.

                    let device_limit = effective_mss;

                    let size = if is_zero_window_probe {
                        // Zero-window probes are exempt from the congestion window: they
                        // are sent precisely when normal transmission is impossible, and
                        // an empty segment elicits no reply, so capping the probe to a
                        // zero length would stall the connection if a window update from
                        // the remote got lost.
                        win_limit.min(device_limit)
                    } else {
                        win_limit.min(device_limit).min(self.cwnd_remaining())
                    };

                    let offset = self.flight_size();
                    let segment_size = size.min(
                        self.tx_queue
                            .len()
                            .checked_sub(offset)
                            .unwrap_or(0),
                    );
                    let retransmitting = self.remote_last_seq < self.remote_max_seq;
                    if retransmitting
                        && self.tx_queue.segment_spans_frames(offset, segment_size)
                    {
                        coalesced_payload = core::mem::take(&mut cx.tx_scratch);
                        self.tx_queue
                            .copy_segment(offset, segment_size, &mut coalesced_payload);
                        repr.payload = &coalesced_payload;
                        payload_len = segment_size;
                    } else if let Some((index, frame)) =
                        self.tx_queue.take_whole(offset, segment_size)
                    {
                        payload_len = frame.len();
                        whole_frame = Some((index, frame));
                    } else if !self.tx_queue.segment_spans_frames(offset, segment_size)
                        && let Seg::Cut(bytes) = self.tx_queue.segment(offset, segment_size)
                    {
                        // A cut inside one frame is borrowed, as fast retransmit does above.
                        repr.payload = bytes;
                        payload_len = bytes.len();
                    } else if segment_size != 0 {
                        coalesced_payload = core::mem::take(&mut cx.tx_scratch);
                        self.tx_queue
                            .copy_segment(offset, segment_size, &mut coalesced_payload);
                        repr.payload = &coalesced_payload;
                        payload_len = segment_size;
                    }

                    offset
                };

                // If we've sent everything we had in the buffer, follow it with the PSH or FIN
                // flags, depending on whether the transmit half of the connection is open.
                if offset + payload_len == self.tx_queue.len() {
                    match self.state {
                        State::FinWait1 | State::LastAck | State::Closing => {
                            repr.control = TcpControl::Fin
                        }
                        State::Established | State::CloseWait if payload_len != 0 => {
                            repr.control = TcpControl::Psh
                        }
                        _ => (),
                    }
                }
            }

            // In FIN-WAIT-2 and TIME-WAIT states we may only transmit ACKs for incoming data or FIN
            State::FinWait2 | State::TimeWait => {}
        }

        let external_payload_len = payload_len
            .checked_sub(repr.payload.len())
            .expect("inline TCP payload exceeds segment payload");
        let segment_len = repr
            .segment_len()
            .checked_add(external_payload_len)
            .expect("TCP segment length exceeds usize");

        if !is_zero_window_probe && repr.is_empty() && external_payload_len == 0 {
            // A pure ACK or window update. A zero window probe with no byte to carry
            // keeps the send cursor's sequence number: past the closed window, it
            // draws an ACK from the remote.
            repr.seq_number = self.acceptable_seq();
        }

        // Trace a summary of what will be sent.
        if payload_len != 0 {
            tcp_trace!(
                "tx buffer: sending {} octets at offset {}",
                payload_len,
                self.flight_size()
            );
        }
        if repr.control != TcpControl::None || payload_len == 0 {
            let flags = match (repr.control, repr.ack_number) {
                (TcpControl::Syn, None) => "SYN",
                (TcpControl::Syn, Some(_)) => "SYN|ACK",
                (TcpControl::Fin, Some(_)) => "FIN|ACK",
                (TcpControl::Rst, Some(_)) => "RST|ACK",
                (TcpControl::Psh, Some(_)) => "PSH|ACK",
                (TcpControl::None, Some(_)) => "ACK",
                _ => "<unreachable>",
            };
            tcp_trace!("sending {}", flags);
        }

        if repr.control == TcpControl::Syn {
            // Fill the MSS option. See RFC 6691 for an explanation of this calculation.
            repr.max_seg_size = Some(self.local_mss(cx) as u16);
        }
        // Only segments without payload: data is sized to the MSS with no room for options.
        if payload_len == 0 && matches!(repr.control, TcpControl::None | TcpControl::Fin) {
            repr.sack_ranges = self.sack_blocks(None);
        }

        // Actually send the packet. If this succeeds, it means the packet is in
        // the device buffer, and its transmission is imminent. If not, we might have
        // a number of problems, e.g. we need neighbor discovery.
        //
        // Bailing out if the packet isn't placed in the device buffer allows us
        // to not waste time waiting for the retransmit timer on packets that we know
        // for sure will not be successfully transmitted.
        ip_repr.set_payload_len(
            repr.buffer_len()
                .checked_add(external_payload_len)
                .expect("TCP packet length exceeds usize"),
        );
        let sent_seq = repr.seq_number;
        let sent_ack = repr.ack_number;
        let sent_control = repr.control;
        let sent_window = repr.window_len;
        let whole_index = whole_frame.as_ref().map(|(index, _)| *index);
        let frame = whole_frame.map(|(_, frame)| frame);
        let (result, returned) = emit(cx, packet_meta, (ip_repr, repr, frame));
        if coalesced_payload.capacity() != 0 {
            cx.tx_scratch = coalesced_payload;
        }
        if let Some(index) = whole_index {
            self.tx_queue.put_back(index, returned.expect("TCP frame was not returned"));
        } else {
            assert!(returned.is_none(), "emit returned a frame for a copied segment");
        }
        if self.orphaned && self.state == State::Closed {
            self.tuple = None;
        }
        // A passive open retries its SYN-ACK even when it cannot leave (no neighbor), so the
        // SYN-ACK give-up still returns the socket to LISTEN.
        if result.is_err()
            && (self.orphaned || self.retry_limited
                || (self.state == State::SynReceived && self.listen_endpoint.port != 0))
            && segment_len > 0
        {
            let delay = self.retransmission_timeout();
            if is_zero_window_probe {
                self.timer.set_for_zero_window_probe(cx.now(), delay);
            } else if !self.timer.is_retransmit() {
                self.timer.set_for_retransmit(cx.now(), delay);
            }
        }
        result?;
        if segment_len > 0 && sent_seq < self.remote_max_seq {
            self.retransmits = self.retransmits.checked_add(1).expect("retransmit count overflow");
        }

        // Reset delayed-ack timer
        match self.ack_delay_timer() {
            AckDelayTimer::Idle => {}
            AckDelayTimer::Waiting(_) => {
                tcp_trace!("stop delayed ack timer")
            }
            AckDelayTimer::Immediate => {
                tcp_trace!("stop delayed ack timer (was force-expired)")
            }
        }
        // Field writes, not set_ack_delay_timer: repr.payload can still borrow tx_queue.
        self.ack_kind = AckKind::Idle;
        self.ack_at = Instant::ZERO;

        // Only now: if the emit failed, the next dispatch resends the hole, since the
        // fast retransmit timer that set the flag has already been cleared.
        if is_fast_retransmit {
            self.pending_fast_retransmit = false;
        }

        // A zero window probe byte counts: the remote may accept and acknowledge it.
        // A pure ACK never ends past the highest sequence number sent.
        self.remote_max_seq = self
            .remote_max_seq
            .max(sent_seq + segment_len);

        // We've sent a packet successfully, so we can update the internal state now.
        self.remote_last_ack = sent_ack;
        self.remote_last_ack_is_marker = false;
        self.remote_last_win_bytes = if sent_control == TcpControl::Syn {
            u32::from(sent_window)
        } else {
            u32::from(sent_window) << self.remote_win_shift
        };

        // Leave the rest of the state intact if sending a zero-window probe.
        if is_zero_window_probe {
            self.rtte.on_send(cx.now(), sent_seq + segment_len);
            self.rtte.on_retransmit();
            let delay = self.retransmission_timeout();
            self.timer.set_for_zero_window_probe(cx.now(), delay);
            return Ok(());
        }

        if segment_len > 0 {
            // Use max() so a fast-retransmit segment (whose seq_number is local_seq_no,
            // well behind the current frontier) doesn't rewind the send cursor. A pure
            // ACK must not move it either: it carries the highest sequence number
            // sent, which is ahead of the cursor after a retransmission timeout.
            self.remote_last_seq = self
                .remote_last_seq
                .max(sent_seq + segment_len);
            self.rtte
                .on_send(cx.now(), sent_seq + segment_len);
            self.congestion_controller
                .post_transmit(cx.now(), segment_len);
        }

        if segment_len > 0 && !self.timer.is_retransmit() {
            // RFC 6298 (5.1) Every time a packet containing data is sent (including a
            // retransmission), if the timer is not running, start it running
            // so that it will expire after RTO seconds.
            let rto = self.retransmission_timeout();
            self.timer.set_for_retransmit(cx.now(), rto);
        }

        if self.state == State::Closed {
            // When aborting a connection, forget about it after sending a single RST packet.
            self.tuple = None;
        }

        Ok(())
    }

    #[allow(clippy::if_same_then_else)]
    pub(crate) fn poll_at(&self) -> PollAt {
        // The logic here mirrors the beginning of dispatch() closely.
        if self.tuple.is_none() {
            // No one to talk to, nothing to transmit.
            PollAt::Ingress
        } else if self.remote_win_len == 0 && !self.tx_queue.is_empty() && self.timer.is_idle() {
            // Dispatch must arm the first probe from the caller's current time.
            PollAt::Now
        } else if self.state == State::Closed {
            // Socket was aborted, we have an RST packet to transmit.
            PollAt::Now
        } else if self.seq_to_transmit() {
            // We have a data or flag packet to transmit.
            PollAt::Now
        } else {
            let want_ack = self.ack_to_transmit();

            let delayed_ack_poll_at = match (want_ack, self.ack_delay_timer()) {
                (false, _) => PollAt::Ingress,
                (true, AckDelayTimer::Idle) => PollAt::Now,
                (true, AckDelayTimer::Waiting(t)) => PollAt::Time(t),
                (true, AckDelayTimer::Immediate) => PollAt::Now,
            };
            // An ACK due now and a significantly raised receive window both answer Now; the ACK
            // check goes first because it computes no window.
            if delayed_ack_poll_at == PollAt::Now || self.window_to_update() {
                return PollAt::Now;
            }

            // We wait for the earliest of our timers to fire.
            *[self.timer.poll_at(), delayed_ack_poll_at]
                .iter()
                .min()
                .unwrap_or(&PollAt::Ingress)
        }
    }
}

impl<'a> fmt::Write for Socket<'a> {
    fn write_str(&mut self, slice: &str) -> fmt::Result {
        let slice = slice.as_bytes();
        if self.send_slice(slice) == Ok(slice.len()) {
            Ok(())
        } else {
            Err(fmt::Error)
        }
    }
}

#[cfg(test)]
#[allow(unsafe_code)]
mod test {
    use super::*;
    use crate::phy::TxPool;
    use crate::wire::{IpCidr, IpRepr};
    use std::ops::{Deref, DerefMut};
    use std::vec::Vec;

    // =========================================================================================//
    // Constants
    // =========================================================================================//

    const LOCAL_PORT: u16 = 80;
    const REMOTE_PORT: u16 = 49500;
    const LISTEN_END: IpListenEndpoint = IpListenEndpoint {
        addr: None,
        port: LOCAL_PORT,
    };
    const TUPLE: Tuple = Tuple {
        local: LOCAL_END,
        remote: REMOTE_END,
    };
    const LOCAL_SEQ: TcpSeqNumber = TcpSeqNumber(10000);
    const REMOTE_SEQ: TcpSeqNumber = TcpSeqNumber(-10001);

    #[test]
    fn isn_depends_on_secret_and_each_tuple_component() {
        let now = Instant::from_millis(10);
        let secret = [1, 2];
        let first = initial_seq_no(secret, TUPLE, now);
        assert_ne!(first, initial_seq_no([3, 4], TUPLE, now));
        assert_ne!(first, initial_seq_no([1, 3], TUPLE, now));
        for tuple in [
            Tuple {
                local: IpEndpoint {
                    port: LOCAL_PORT + 1,
                    ..TUPLE.local
                },
                ..TUPLE
            },
            Tuple {
                remote: IpEndpoint {
                    port: REMOTE_PORT + 1,
                    ..TUPLE.remote
                },
                ..TUPLE
            },
            Tuple {
                local: IpEndpoint {
                    addr: TUPLE.remote.addr,
                    ..TUPLE.local
                },
                ..TUPLE
            },
            Tuple {
                remote: IpEndpoint {
                    addr: TUPLE.local.addr,
                    ..TUPLE.remote
                },
                ..TUPLE
            },
        ] {
            assert_ne!(first, initial_seq_no(secret, tuple, now));
        }
    }

    #[test]
    fn isn_clock_ticks_every_four_microseconds_and_wraps() {
        let isn = |micros| initial_seq_no([1, 2], TUPLE, Instant::from_micros(micros)).0 as u32;
        assert_eq!(isn(3), isn(0));
        assert_eq!(isn(4).wrapping_sub(isn(0)), 1);
        assert_eq!(isn(1000).wrapping_sub(isn(0)), 250);
        let clock_wrap = (1_i64 << 32) * 4;
        assert_eq!(isn(clock_wrap), isn(0));
        assert_eq!(
            isn(clock_wrap + 500).wrapping_sub(isn(clock_wrap - 500)),
            250
        );
        // Force the final ISN, including its hash offset, across u32::MAX.
        let before_wrap = i64::from(u32::MAX.wrapping_sub(isn(0))) * 4;
        assert_eq!(isn(before_wrap), u32::MAX);
        assert_eq!(isn(before_wrap + 1000), 249);
    }

    use crate::wire::Ipv4Address as IpvXAddress;
    use crate::wire::Ipv4Repr as IpvXRepr;
    use IpRepr::Ipv4 as IpReprIpvX;

    const LOCAL_ADDR: IpvXAddress = IpvXAddress::new(192, 168, 1, 1);
    const REMOTE_ADDR: IpvXAddress = IpvXAddress::new(192, 168, 1, 2);
    const OTHER_ADDR: IpvXAddress = IpvXAddress::new(192, 168, 1, 3);

    const BASE_MSS: u16 = 1460;

    const LOCAL_END: IpEndpoint = IpEndpoint {
        addr: IpAddress::Ipv4(LOCAL_ADDR),
        port: LOCAL_PORT,
    };
    const REMOTE_END: IpEndpoint = IpEndpoint {
        addr: IpAddress::Ipv4(REMOTE_ADDR),
        port: REMOTE_PORT,
    };

    const SEND_IP_TEMPL: IpRepr = IpReprIpvX(IpvXRepr {
        src_addr: LOCAL_ADDR,
        dst_addr: REMOTE_ADDR,
        next_header: IpProtocol::Tcp,
        payload_len: 20,
        hop_limit: 64,
    });
    const SEND_TEMPL: TcpRepr<'static> = TcpRepr {
        src_port: REMOTE_PORT,
        dst_port: LOCAL_PORT,
        control: TcpControl::None,
        seq_number: TcpSeqNumber(0),
        ack_number: Some(TcpSeqNumber(0)),
        window_len: 256,
        window_scale: None,
        max_seg_size: None,
        sack_permitted: false,
        sack_ranges: [None, None, None],
        timestamp: None,
        payload: &[],
    };
    const _RECV_IP_TEMPL: IpRepr = IpReprIpvX(IpvXRepr {
        src_addr: LOCAL_ADDR,
        dst_addr: REMOTE_ADDR,
        next_header: IpProtocol::Tcp,
        payload_len: 20,
        hop_limit: 64,
    });
    const RECV_TEMPL: TcpRepr<'static> = TcpRepr {
        src_port: LOCAL_PORT,
        dst_port: REMOTE_PORT,
        control: TcpControl::None,
        seq_number: TcpSeqNumber(0),
        ack_number: Some(TcpSeqNumber(0)),
        window_len: 64,
        window_scale: None,
        max_seg_size: None,
        sack_permitted: false,
        sack_ranges: [None, None, None],
        timestamp: None,
        payload: &[],
    };

    /// Segment builders over `SEND_TEMPL`/`RECV_TEMPL`; each sets one field.
    trait SegBuild<'a>: Sized {
        fn seq(self, seq: TcpSeqNumber) -> Self;
        fn ack(self, ack: TcpSeqNumber) -> Self;
        fn ack_opt(self, ack: Option<TcpSeqNumber>) -> Self;
        fn no_ack(self) -> Self {
            self.ack_opt(None)
        }
        fn win(self, window_len: u16) -> Self;
        fn ctl(self, control: TcpControl) -> Self;
        fn syn(self) -> Self {
            self.ctl(TcpControl::Syn)
        }
        fn fin(self) -> Self {
            self.ctl(TcpControl::Fin)
        }
        fn rst(self) -> Self {
            self.ctl(TcpControl::Rst)
        }
        fn psh(self) -> Self {
            self.ctl(TcpControl::Psh)
        }
        fn mss(self, mss: u16) -> Self {
            self.mss_opt(Some(mss))
        }
        fn mss_opt(self, mss: Option<u16>) -> Self;
        fn wscale(self, shift: u8) -> Self {
            self.wscale_opt(Some(shift))
        }
        fn wscale_opt(self, shift: Option<u8>) -> Self;
        fn sack_perm(self, permitted: bool) -> Self;
        fn sack(self, ranges: [Option<(u32, u32)>; 3]) -> Self;
        fn src_port(self, port: u16) -> Self;
        fn dst_port(self, port: u16) -> Self;
        fn data<'b>(self, payload: &'b [u8]) -> TcpRepr<'b>
        where
            'a: 'b;
    }

    impl<'a> SegBuild<'a> for TcpRepr<'a> {
        fn seq(self, seq_number: TcpSeqNumber) -> Self {
            TcpRepr { seq_number, ..self }
        }
        fn ack(self, ack: TcpSeqNumber) -> Self {
            self.ack_opt(Some(ack))
        }
        fn ack_opt(self, ack_number: Option<TcpSeqNumber>) -> Self {
            TcpRepr { ack_number, ..self }
        }
        fn win(self, window_len: u16) -> Self {
            TcpRepr { window_len, ..self }
        }
        fn ctl(self, control: TcpControl) -> Self {
            TcpRepr { control, ..self }
        }
        fn mss_opt(self, max_seg_size: Option<u16>) -> Self {
            TcpRepr { max_seg_size, ..self }
        }
        fn wscale_opt(self, window_scale: Option<u8>) -> Self {
            TcpRepr { window_scale, ..self }
        }
        fn sack_perm(self, sack_permitted: bool) -> Self {
            TcpRepr { sack_permitted, ..self }
        }
        fn sack(self, sack_ranges: [Option<(u32, u32)>; 3]) -> Self {
            TcpRepr { sack_ranges, ..self }
        }
        fn src_port(self, src_port: u16) -> Self {
            TcpRepr { src_port, ..self }
        }
        fn dst_port(self, dst_port: u16) -> Self {
            TcpRepr { dst_port, ..self }
        }
        fn data<'b>(self, payload: &'b [u8]) -> TcpRepr<'b>
        where
            'a: 'b,
        {
            TcpRepr { payload, ..self }
        }
    }

    // =========================================================================================//
    // Helper functions
    // =========================================================================================//

    struct TestSocket {
        socket: Socket<'static>,
        cx: Context,
    }

    impl Deref for TestSocket {
        type Target = Socket<'static>;
        fn deref(&self) -> &Self::Target {
            &self.socket
        }
    }

    impl DerefMut for TestSocket {
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.socket
        }
    }

    fn frame_payload<'b>(repr: TcpRepr<'b>, frame: &'b Option<OwnedFrame>) -> TcpRepr<'b> {
        TcpRepr {
            payload: frame.as_ref().map_or(repr.payload, core::ops::Deref::deref),
            ..repr
        }
    }

    #[track_caller]
    fn send(
        socket: &mut TestSocket,
        timestamp: Instant,
        repr: &TcpRepr,
    ) -> Option<TcpRepr<'static>> {
        send_frame(
            socket,
            timestamp,
            repr,
            RxBuf::from_vec(repr.payload.to_vec()),
        )
    }

    /// Delivers `repr` carrying `frame`'s bytes; the interface sent any reply.
    #[track_caller]
    fn send_frame(
        socket: &mut TestSocket,
        timestamp: Instant,
        repr: &TcpRepr,
        frame: RxBuf,
    ) -> Option<TcpRepr<'static>> {
        let reply = deliver(socket, timestamp, repr, frame);
        if let Some(reply) = &reply {
            socket.socket.reply_sent(reply);
        }
        reply
    }

    /// Delivers `repr` carrying `frame`'s bytes and returns the reply without reporting it
    /// sent or dropped; the caller does, as the interface would.
    #[track_caller]
    fn deliver(
        socket: &mut TestSocket,
        timestamp: Instant,
        repr: &TcpRepr,
        frame: RxBuf,
    ) -> Option<TcpRepr<'static>> {
        socket.cx.set_now(timestamp);

        let ip_repr = IpReprIpvX(IpvXRepr {
            src_addr: REMOTE_ADDR,
            dst_addr: LOCAL_ADDR,
            next_header: IpProtocol::Tcp,
            payload_len: repr.buffer_len(),
            hop_limit: 64,
        });
        net_trace!("send: {}", repr);

        assert!(socket.socket.accepts(&mut socket.cx, &ip_repr, repr));

        let repr = TcpRepr {
            payload: frame.as_slice(),
            ..*repr
        };
        let (reply, pending) = socket.socket.process(&mut socket.cx, &ip_repr, &repr);
        if let Some(pending) = pending {
            socket.socket.commit_rx(frame, pending);
        }
        reply.map(|(_ip_repr, repr)| {
            net_trace!("recv: {}", repr);
            repr
        })
    }

    #[track_caller]
    fn recv<F>(socket: &mut TestSocket, timestamp: Instant, mut f: F)
    where
        F: FnMut(Result<TcpRepr, ()>),
    {
        socket.cx.set_now(timestamp);

        let mut sent = 0;
        let result = socket
            .socket
            .dispatch(&mut socket.cx, |_, _, (ip_repr, tcp_repr, frame)| {
                let tcp_repr = frame_payload(tcp_repr, &frame);
                assert_eq!(ip_repr.next_header(), IpProtocol::Tcp);
                assert_eq!(ip_repr.src_addr(), LOCAL_ADDR.into());
                assert_eq!(ip_repr.dst_addr(), REMOTE_ADDR.into());
                assert_eq!(ip_repr.payload_len(), tcp_repr.buffer_len());

                net_trace!("recv: {}", tcp_repr);
                sent += 1;
                (Ok(f(Ok(tcp_repr))), frame.map(OwnedFrame::freeze))
            });
        match result {
            Ok(()) => assert_eq!(sent, 1, "Exactly one packet should be sent"),
            Err(e) => f(Err(e)),
        }
    }

    #[track_caller]
    fn recv_nothing(socket: &mut TestSocket, timestamp: Instant) {
        socket.cx.set_now(timestamp);

        let mut fail = false;
        let result: Result<(), ()> = socket.socket.dispatch(&mut socket.cx, |_, _, (_, _, frame)| {
            fail = true;
            (Ok(()), frame.map(OwnedFrame::freeze))
        });
        if fail {
            panic!("Should not send a packet")
        }

        assert_eq!(result, Ok(()))
    }

    #[collapse_debuginfo(yes)]
    macro_rules! send {
        ($socket:ident, $repr:expr) =>
            (send!($socket, time 0, $repr));
        ($socket:ident, $repr:expr, $result:expr) =>
            (send!($socket, time 0, $repr, $result));
        ($socket:ident, time $time:expr, $repr:expr) =>
            (send!($socket, time $time, $repr, None));
        ($socket:ident, time $time:expr, $repr:expr, $result:expr) =>
            (assert_eq!(send(&mut $socket, Instant::from_millis($time), &$repr), $result));
    }

    #[collapse_debuginfo(yes)]
    macro_rules! recv {
        ($socket:ident, [$( $repr:expr ),*]) => ({
            $( recv!($socket, Ok($repr)); )*
            recv_nothing!($socket)
        });
        ($socket:ident, time $time:expr, [$( $repr:expr ),*]) => ({
            $( recv!($socket, time $time, Ok($repr)); )*
            recv_nothing!($socket, time $time)
        });
        ($socket:ident, $result:expr) =>
            (recv!($socket, time 0, $result));
        ($socket:ident, time $time:expr, $result:expr) =>
            (recv(&mut $socket, Instant::from_millis($time), |result| {
                // Most of the time we don't care about the PSH flag.
                let result = result.map(|mut repr| {
                    repr.control = repr.control.quash_psh();
                    repr
                });
                assert_eq!(result, $result)
            }));
        ($socket:ident, time $time:expr, $result:expr, exact) =>
            (recv(&mut $socket, Instant::from_millis($time), |repr| assert_eq!(repr, $result)));
    }

    #[collapse_debuginfo(yes)]
    macro_rules! recv_nothing {
        ($socket:ident) => (recv_nothing!($socket, time 0));
        ($socket:ident, time $time:expr) => (recv_nothing(&mut $socket, Instant::from_millis($time)));
    }

    #[collapse_debuginfo(yes)]
    macro_rules! sanity {
        ($socket1:expr, $socket2:expr) => {{
            let (s1, s2) = ($socket1, $socket2);
            assert_eq!(s1.state, s2.state, "state");
            assert_eq!(s1.tuple, s2.tuple, "tuple");
            assert_eq!(s1.local_seq_no, s2.local_seq_no, "local_seq_no");
            assert_eq!(s1.remote_seq_no, s2.remote_seq_no, "remote_seq_no");
            assert_eq!(s1.remote_last_seq, s2.remote_last_seq, "remote_last_seq");
            assert_eq!(s1.remote_max_seq, s2.remote_max_seq, "remote_max_seq");
            assert_eq!(s1.remote_last_ack, s2.remote_last_ack, "remote_last_ack");
            assert_eq!(s1.remote_last_ack_is_marker, s2.remote_last_ack_is_marker,
                       "remote_last_ack_is_marker");
            assert_eq!(s1.remote_last_win_bytes, s2.remote_last_win_bytes, "remote_last_win_bytes");
            assert_eq!(s1.remote_win_len, s2.remote_win_len, "remote_win_len");
            assert_eq!(s1.timer, s2.timer, "timer");
        }};
    }

    fn drain_bytes(socket: &mut Socket) -> Vec<u8> {
        let mut bytes = Vec::new();
        loop {
            match socket.recv() {
                Ok(Some(frame)) => bytes.extend_from_slice(frame.payload()),
                Ok(None) | Err(RecvError::Finished) => return bytes,
                Err(error) => panic!("receive failed: {error}"),
            }
        }
    }

    fn socket() -> TestSocket {
        socket_with_buffer_sizes(64, 64)
    }

    fn socket_with_buffer_sizes(tx_len: usize, rx_len: usize) -> TestSocket {
        let (iface, _, _) = crate::tests::setup_eth();

        let mut socket = Socket::test_socket(rx_len, tx_len);
        socket.set_ack_delay(None);
        TestSocket {
            socket,
            cx: iface.inner,
        }
    }

    struct MtuDevice(crate::tests::TestingDevice, usize);

    impl crate::phy::Device for MtuDevice {
        type RxToken<'a> = crate::tests::RxToken;
        type TxToken<'a> = crate::tests::TxToken<'a>;
        type FrameToken<'a> = crate::tests::FrameToken<'a>;

        fn capabilities(&self) -> crate::phy::DeviceCapabilities {
            crate::phy::DeviceCapabilities {
                max_transmission_unit: self.1,
                ..self.0.capabilities()
            }
        }

        fn receive(&mut self, now: Instant) -> Option<Self::RxToken<'_>> {
            self.0.receive(now)
        }

        fn transmit(&mut self, now: Instant) -> Option<Self::TxToken<'_>> {
            self.0.transmit(now)
        }

        fn transmit_frame(&mut self, now: Instant) -> Option<Self::FrameToken<'_>> {
            self.0.transmit_frame(now)
        }
    }

    fn receive_window_socket(ip_mtu: usize, capacity: usize) -> TestSocket {
        let mut device = MtuDevice(
            crate::tests::TestingDevice::new(crate::phy::Medium::Ethernet),
            ip_mtu + crate::wire::ETHERNET_HEADER_LEN,
        );
        let mut iface = crate::iface::Interface::new(
            crate::iface::Config::new(crate::tests::HARDWARE.into()),
            &mut device,
            Instant::ZERO,
        );
        iface.update_ip_addrs(|addrs| {
            addrs.push(IpCidr::new(LOCAL_ADDR.into(), 24)).unwrap();
        });
        iface.resolve_neighbor(REMOTE_ADDR, crate::tests::PEER_HARDWARE);
        let mut s = socket_with_buffer_sizes(64, capacity);
        s.cx = iface.inner;
        s
    }

    fn open_receive_window(mut s: &mut TestSocket, active: bool, peer_mss: Option<u16>) -> u16 {
        if active {
            s.socket.connect(&mut s.cx, REMOTE_END, LOCAL_END).unwrap();
            recv(s, Instant::ZERO, |result| {
                assert_eq!(result.unwrap().control, TcpControl::Syn);
            });
        } else {
            s.listen(LISTEN_END).unwrap();
        }
        send!(s, SEND_TEMPL.syn().seq(REMOTE_SEQ).ack_opt(active.then_some(LOCAL_SEQ + 1))
            .mss_opt(peer_mss).wscale(1));
        let mut window = None;
        recv(s, Instant::ZERO, |result| {
            let reply = result.unwrap();
            assert_eq!(reply.ack_number, Some(REMOTE_SEQ + 1));
            assert_eq!(reply.control, if active { TcpControl::None } else { TcpControl::Syn });
            window = Some(reply.window_len);
        });
        if !active {
            send!(s, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1));
        }
        assert_eq!(s.state(), State::Established);
        window.unwrap()
    }

    #[test]
    fn contiguous_payload_survives_advertised_window_edge() {
        for (ack_behind, advertised) in [(0, 0), (6, 6), (0, 2)] {
            let mut s = socket_established_with_buffer_sizes(64, 4096);
            let next = s.next_receive_seq();
            s.remote_last_ack = Some(next - ack_behind);
            s.remote_last_win_bytes = advertised;

            let contiguous = SEND_TEMPL.seq(next).ack(LOCAL_SEQ + 1).data(b"abcdef");
            let _ = send(&mut s, Instant::ZERO, &contiguous);
            assert_eq!(drain_bytes(&mut s), b"abcdef", "ack behind {ack_behind}, window {advertised}");
        }
    }

    #[test]
    fn receive_window_reorders_segments_and_rejects_outside_edge() {
        let mut s = receive_window_socket(1500, 6);
        assert_eq!(open_receive_window(&mut s, true, Some(BASE_MSS)), 6);
        let ack = receive_window_segment(&mut s, 3, b"def");
        assert_eq!(ack.ack_number, Some(REMOTE_SEQ + 1));
        assert_eq!(ack.window_len, 6);
        let ack = receive_window_segment(&mut s, 6, b"x");
        assert_eq!(ack.ack_number, Some(REMOTE_SEQ + 1));
        let ack = receive_window_segment(&mut s, 0, b"abc");
        assert_eq!(ack.ack_number, Some(REMOTE_SEQ + 7));
        assert_eq!(ack.window_len, 6);
        assert_eq!(drain_bytes(&mut s), b"abcdef");
    }

    fn connect_with_mss_cap(s: &mut TestSocket, advertised_mss: u16, peer_mss: u16) {
        s.socket.connect(&mut s.cx, REMOTE_END, LOCAL_END).unwrap();
        recv(s, Instant::ZERO, |result| {
            let syn = result.unwrap();
            assert_eq!(syn.control, TcpControl::Syn);
            assert_eq!(syn.ack_number, None);
            assert_eq!(syn.max_seg_size, Some(advertised_mss));
        });
        assert_eq!(
            send(s, Instant::ZERO, &SEND_TEMPL.syn().seq(REMOTE_SEQ).ack(LOCAL_SEQ + 1)
                .mss(peer_mss).win(4096)),
            None
        );
        recv(s, Instant::ZERO, |result| {
            let ack = result.unwrap();
            assert_eq!(ack.control, TcpControl::None);
            assert_eq!(ack.ack_number, Some(REMOTE_SEQ + 1));
            assert!(ack.payload.is_empty());
        });
        assert_eq!(s.state(), State::Established);
    }

    #[test]
    fn recv_frames_carry_arrival_timestamps_in_order() {
        let mut s = socket_established_with_buffer_sizes(64, 4096);
        for (offset, payload, stamp) in [(3, b"def", 1), (6, b"ghi", 0), (0, b"abc", 3)] {
            let mut frame = RxBuf::from_vec(payload.to_vec());
            frame.set_rx_timestamp(stamp);
            send_frame(
                &mut s,
                Instant::ZERO,
                &SEND_TEMPL.seq(REMOTE_SEQ + 1 + offset).ack(LOCAL_SEQ + 1).data(payload),
                frame,
            );
        }
        let mut received = Vec::new();
        while let Some(frame) = s.recv().unwrap() {
            received.push((frame.payload().to_vec(), frame.rx_timestamp()));
        }
        assert_eq!(
            received,
            vec![
                (b"abc".to_vec(), 3),
                (b"def".to_vec(), 1),
                (b"ghi".to_vec(), 0)
            ]
        );
        assert_eq!(s.recv_queue(), 0);
    }

    fn send_mss_cap_payload(s: &mut TestSocket, mss: usize) {
        let data = vec![0xa5; mss * 2];
        assert_eq!(s.send_slice(&data), Ok(data.len()));
        for offset in [0, mss] {
            recv(s, Instant::ZERO, |result| {
                let segment = result.unwrap();
                assert_eq!(segment.seq_number, LOCAL_SEQ + 1 + offset);
                assert_eq!(segment.payload, &data[offset..offset + mss]);
            });
        }
        recv_nothing(s, Instant::ZERO);
    }

    #[test]
    fn connect_mss_cap_limits_syn_and_payload() {
        let mut s = socket_with_buffer_sizes(4096, 4096);
        s.set_mss_cap(Some(512));
        connect_with_mss_cap(&mut s, 512, BASE_MSS);
        send_mss_cap_payload(&mut s, 512);
    }

    #[test]
    fn mss_cap_applies_to_listen() {
        let mut s = socket_with_buffer_sizes(4096, 4096);
        s.set_mss_cap(Some(512));
        s.listen(LISTEN_END).unwrap();
        send!(s, SEND_TEMPL.syn().seq(REMOTE_SEQ).no_ack().mss(BASE_MSS).win(4096));
        recv(&mut s, Instant::ZERO, |result| {
            let syn_ack = result.unwrap();
            assert_eq!(syn_ack.control, TcpControl::Syn);
            assert_eq!(syn_ack.ack_number, Some(REMOTE_SEQ + 1));
            assert_eq!(syn_ack.max_seg_size, Some(512));
        });
        send!(s, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(4096));
        assert_eq!(s.state(), State::Established);
        send_mss_cap_payload(&mut s, 512);
        recv(&mut s, Instant::from_millis(300), |result| {
            assert_eq!(result.unwrap().payload, &[0xa5; 512]);
        });
        assert_eq!(s.congestion_controller.window(), 512);
    }

    fn socket_syn_received_with_buffer_sizes(tx_len: usize, rx_len: usize) -> TestSocket {
        let mut s = socket_with_buffer_sizes(tx_len, rx_len);
        s.state = State::SynReceived;
        s.tuple = Some(TUPLE);
        s.local_seq_no = LOCAL_SEQ;
        s.remote_seq_no = REMOTE_SEQ + 1;
        s.remote_last_seq = LOCAL_SEQ;
        s.remote_max_seq = LOCAL_SEQ;
        s.remote_win_len = 256;
        s.max_snd_wnd = 256;
        s.remote_win_seq = REMOTE_SEQ;
        s
    }

    fn socket_syn_received() -> TestSocket {
        socket_syn_received_with_buffer_sizes(64, 64)
    }

    fn socket_syn_sent_with_buffer_sizes(tx_len: usize, rx_len: usize) -> TestSocket {
        let mut s = socket_with_buffer_sizes(tx_len, rx_len);
        s.socket.connect(&mut s.cx, REMOTE_END, LOCAL_END).unwrap();
        s
    }

    fn socket_syn_sent() -> TestSocket {
        socket_syn_sent_with_buffer_sizes(64, 64)
    }

    fn socket_established_with_buffer_sizes(tx_len: usize, rx_len: usize) -> TestSocket {
        let mut s = socket_syn_received_with_buffer_sizes(tx_len, rx_len);
        s.state = State::Established;
        s.local_seq_no = LOCAL_SEQ + 1;
        s.bytes_acked = 1;
        s.remote_last_seq = LOCAL_SEQ + 1;
        s.remote_max_seq = LOCAL_SEQ + 1;
        s.remote_last_ack = Some(REMOTE_SEQ + 1);
        s.remote_last_win_bytes = u32::from(s.scaled_window()) << s.remote_win_shift;
        s
    }

    fn socket_with_scaled_window(shift: u8) -> TestSocket {
        let mut s = socket_established_with_buffer_sizes(64, 65536);
        assert_eq!(s.cx.ip_mtu(), 1500);
        s.remote_win_shift = shift;
        s.remote_last_win_bytes = u32::from(u16::try_from(65536usize >> shift).unwrap_or(u16::MAX)) << shift;
        s
    }

    fn receive_window_segment(
        s: &mut TestSocket,
        offset: usize,
        payload: &[u8],
    ) -> TcpRepr<'static> {
        let reply = send(
            s,
            Instant::from_millis(0),
            &SEND_TEMPL.seq(REMOTE_SEQ + 1 + offset).ack(LOCAL_SEQ + 1).data(payload),
        );
        reply.unwrap_or_else(|| {
            let mut ack = None;
            recv(s, Instant::from_millis(0), |reply| {
                let reply = reply.unwrap();
                assert!(reply.payload.is_empty());
                ack = Some(TcpRepr {
                    payload: &[],
                    ..reply
                });
            });
            ack.unwrap()
        })
    }

    #[test]
    fn unread_data_crosses_sequence_wrap_and_successive_windows() {
        let mut s = socket_established_with_buffer_sizes(64, 4096);
        let bytes: Vec<u8> = (0..80000).map(|i| (i % 251) as u8).collect();
        let first_ack = receive_window_segment(&mut s, 0, &bytes[..1000]);
        assert_eq!(first_ack.ack_number, Some(REMOTE_SEQ + 1001));
        assert_eq!(first_ack.window_len, 4096);
        let held = s.recv().unwrap().unwrap();
        assert_eq!(held.payload(), &bytes[..1000]);

        for (index, chunk) in bytes[1000..].chunks(1000).enumerate() {
            let offset = 1000 + index * 1000;
            let ack = receive_window_segment(&mut s, offset, chunk);
            assert_eq!(ack.ack_number, Some(REMOTE_SEQ + 1 + offset + chunk.len()));
            assert_eq!(ack.window_len, 4096);
        }
        assert_eq!(s.recv_queue(), 79000);
        assert_eq!(held.payload(), &bytes[..1000]);
        assert_eq!(drain_bytes(&mut s), bytes[1000..]);
        assert!(s.recv().unwrap().is_none());
        drop(s);
        assert_eq!(held.payload(), &bytes[..1000]);
    }

    /// Past `MAX_OUT_OF_ORDER_VIEWS` frames held beyond its gap, a socket refuses another
    /// out-of-order segment with an ACK at the in-order edge, and still stores in-order data;
    /// once the gap fills, out-of-order data is taken again. A resend of held data at the cap
    /// is a duplicate, answered with its D-SACK block, not refused.
    #[test]
    fn out_of_order_views_are_capped_per_socket() {
        let mut s = socket_established_with_buffer_sizes(64, 4096);
        s.remote_has_sack = true;
        for index in 0..MAX_OUT_OF_ORDER_VIEWS {
            send(&mut s, Instant::ZERO, &SEND_TEMPL.seq(REMOTE_SEQ + 3 + 2 * index).ack(LOCAL_SEQ + 1).data(b"x"));
        }
        assert_eq!(s.rx_refused_segments(), 0);
        let held = REMOTE_SEQ + 3;
        let ack = send(&mut s, Instant::ZERO, &SEND_TEMPL.seq(held).ack(LOCAL_SEQ + 1).data(b"x"));
        assert_eq!(ack.unwrap().sack_ranges[0], Some((held.0 as u32, (held + 1).0 as u32)));
        assert_eq!(s.rx_refused_segments(), 0);
        let past = REMOTE_SEQ + 3 + 2 * MAX_OUT_OF_ORDER_VIEWS;
        let ack = send(&mut s, Instant::ZERO, &SEND_TEMPL.seq(past).ack(LOCAL_SEQ + 1).data(b"y"));
        assert_eq!(ack.unwrap().ack_number, Some(REMOTE_SEQ + 1));
        assert_eq!(s.rx_refused_segments(), 1);

        // In-order bytes join the first held frame; one frame fewer is out of order.
        send(&mut s, Instant::ZERO, &SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(b"ab"));
        assert_eq!(drain_bytes(&mut s), b"abx");
        send(&mut s, Instant::ZERO, &SEND_TEMPL.seq(past).ack(LOCAL_SEQ + 1).data(b"y"));
        assert_eq!(s.rx_refused_segments(), 1);
    }

    /// Pruning takes the frame farthest from the in-order data first; a FIN past the gap lies
    /// beyond it and goes with it. Filling the gap then delivers what stayed, and the resent
    /// FIN ends the stream.
    #[test]
    fn prune_takes_the_farthest_frame_and_the_fin_past_it() {
        let fin = SEND_TEMPL.fin().seq(REMOTE_SEQ + 1 + 3300).ack(LOCAL_SEQ + 1).data(&[3; 100]);
        let mut s = socket_with_scaled_window(2);
        for index in 1..=2 {
            receive_window_segment(&mut s, index * 1100, &[index as u8; 1100]);
        }
        send(&mut s, Instant::ZERO, &fin);
        assert_eq!(s.rx_fin_seq, Some(REMOTE_SEQ + 1 + 3400));

        assert_eq!(s.prune_out_of_order(1), 1);
        assert_eq!(s.rx_fin_seq, None);
        let ack = receive_window_segment(&mut s, 0, &[0; 1100]);
        assert_eq!(ack.ack_number, Some(REMOTE_SEQ + 1 + 3300));
        assert_eq!(s.state, State::Established);
        send(&mut s, Instant::ZERO, &fin);
        assert_eq!(s.state, State::CloseWait);
        let expected = [[0; 1100], [1; 1100], [2; 1100]].concat();
        assert_eq!(drain_bytes(&mut s), [&expected[..], &[3; 100][..]].concat());
        assert_eq!(s.recv().unwrap_err(), RecvError::Finished);
    }

    fn socket_established() -> TestSocket {
        socket_established_with_buffer_sizes(64, 64)
    }

    /// Established through a handshake whose SYN-ACK was acknowledged `rtt` after it left,
    /// at time 0. One sample R gives SRTT = R, RTTVAR = R/2, so RTO = max(50 ms, 3R).
    fn socket_established_with_rtt(rtt: Duration) -> TestSocket {
        let mut s = socket_syn_received();
        let sent_at = Instant::ZERO - rtt;
        recv(&mut s, sent_at, |result| {
            assert_eq!(result.unwrap().control, TcpControl::Syn);
        });
        send!(s, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1));
        assert_eq!(s.state, State::Established);
        assert_eq!(u64::from(s.rtte.srtt), rtt.total_micros());
        s
    }

    fn frame_socket(byte_cap: usize, mss: usize, source: TxSource) -> TestSocket {
        let mut s = socket_established();
        s.tx_queue = TxQueue::new(byte_cap, source);
        s.tx_seg_bytes = u32::try_from(mss).unwrap();
        s.remote_mss = u16::try_from(mss).unwrap();
        s
    }

    fn owned_frame(source: &TxSource, bytes: &[u8]) -> ImmutableFrame {
        let mut frame = source.alloc().expect("test TX source is empty");
        frame.as_mut()[..bytes.len()].copy_from_slice(bytes);
        frame.truncate(bytes.len());
        frame.freeze()
    }

    #[test]
    fn frame_send_frame_foreign() {
        let source = crate::tests::tx_test_source(8);
        let foreign = crate::tests::tx_test_source(8);
        let mut s = frame_socket(8, 4, source);
        let frame = owned_frame(&foreign, b"a");
        let (returned, error) = s.send_frame(frame).unwrap_err();
        assert_eq!(error, SendFrameError::Foreign);
        assert_eq!(returned.as_ref(), b"a");
    }

    #[test]
    fn frame_send_frame_full_bytes() {
        let source = crate::tests::tx_test_source(8);
        let mut s = frame_socket(3, 4, source.clone());
        let (returned, error) = s.send_frame(owned_frame(&source, b"abcd")).unwrap_err();
        assert_eq!(error, SendFrameError::Full);
        assert_eq!(returned.as_ref(), b"abcd");
    }

    #[test]
    fn frame_longer_than_mss_is_one_entry_sent_by_copy() {
        let alloc = TxPool::new(8);
        let source = TxSource::new(alloc.clone());
        let mut s = frame_socket(8, 4, source.clone());
        assert!(s.send_frame(owned_frame(&source, b"abcdef")).is_ok());
        assert_eq!((s.send_queue(), s.tx_queue.frames()), (6, 1));
        assert_eq!(alloc.live(), 1);
        for (offset, expected) in [(0, &b"abcd"[..]), (4, &b"ef"[..])] {
            let (_, seq, payload, whole) = emit_frame_segment(&mut s);
            assert_eq!((seq, payload), (LOCAL_SEQ + 1 + offset, expected.to_vec()));
            assert!(!whole);
        }
        assert_eq!(alloc.live(), 1);
    }

    #[test]
    fn frame_send_slice_appends_to_unsent_unique_tail_only() {
        let source = crate::tests::tx_test_source(8);
        let mut s = frame_socket(8, 4, source);
        assert_eq!(s.send_slice(b"ab"), Ok(2));
        assert_eq!(s.send_slice(b"cd"), Ok(2));
        assert_eq!(s.tx_queue.frames(), 1);
        let (_, frame) = s.tx_queue.take_whole(0, 4).expect("missing tail frame");
        assert_eq!(frame.as_ref(), b"abcd");
    }

    fn emit_frame_segment(s: &mut TestSocket) -> (TcpControl, TcpSeqNumber, Vec<u8>, bool) {
        let mut emitted = None;
        s.socket
            .dispatch(&mut s.cx, |_, _, (_, repr, frame)| {
                let payload = frame.as_ref().map_or(repr.payload, core::ops::Deref::deref).to_vec();
                emitted = Some((repr.control, repr.seq_number, payload, frame.is_some()));
                (Ok::<_, ()>(()), frame.map(OwnedFrame::freeze))
            })
            .unwrap();
        emitted.expect("missing TCP segment")
    }

    fn ack_frame_bytes(mut s: &mut TestSocket, count: usize) {
        send!(s, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1 + count));
    }

    #[test]
    fn frame_fin_rides_last_whole_frame() {
        let source = crate::tests::tx_test_source(8);
        let mut s = frame_socket(8, 4, source.clone());
        assert!(s.send_frame(owned_frame(&source, b"abcd")).is_ok());
        s.close();
        let (control, _, payload, whole) = emit_frame_segment(&mut s);
        assert_eq!((control, payload, whole), (TcpControl::Fin, b"abcd".to_vec(), true));
    }

    #[test]
    fn frame_zero_window_probe_cuts_one_byte() {
        let source = crate::tests::tx_test_source(8);
        let mut s = frame_socket(8, 4, source.clone());
        assert!(s.send_frame(owned_frame(&source, b"abcd")).is_ok());
        s.remote_win_len = 0;
        s.timer = Timer::ZeroWindowProbe {
            expires_at: Instant::ZERO,
            backoff_applied: true,
        };
        let (_, _, payload, whole) = emit_frame_segment(&mut s);
        assert_eq!(payload, b"a");
        assert!(!whole);
    }

    /// A frame queued after the tail was sent is its own entry: the window that reopens
    /// takes it whole.
    #[test]
    fn frame_window_reopens_across_frames() {
        let source = crate::tests::tx_test_source(8);
        let mut s = frame_socket(8, 4, source.clone());
        assert!(s.send_frame(owned_frame(&source, b"ab")).is_ok());
        s.remote_win_len = 2;
        assert_eq!(emit_frame_segment(&mut s), (TcpControl::Psh, LOCAL_SEQ + 1, b"ab".to_vec(), true));
        assert!(s.send_frame(owned_frame(&source, b"cd")).is_ok());
        ack_frame_bytes(&mut s, 2);
        s.remote_win_len = 4;
        let (_, _, payload, whole) = emit_frame_segment(&mut s);
        assert_eq!(payload, b"cd");
        assert!(whole);
    }

    /// Small frames queued with nothing sent in between share one segment: each is copied into
    /// the unsent tail while the tail stays within a segment, and its own frame is freed. A
    /// frame that would make the tail longer than a segment starts a new entry.
    #[test]
    fn small_frames_coalesce_into_one_segment() {
        let source = crate::tests::tx_test_source(8);
        let mut s = frame_socket(16, 8, source.clone());
        for bytes in [&b"one"[..], b"two", b"xy"] {
            assert!(s.send_frame(owned_frame(&source, bytes)).is_ok());
        }
        assert!(s.send_frame(owned_frame(&source, b"six")).is_ok());
        let (_, seq, payload, _) = emit_frame_segment(&mut s);
        assert_eq!((seq, payload), (LOCAL_SEQ + 1, b"onetwoxy".to_vec()));
        let (_, seq, payload, whole) = emit_frame_segment(&mut s);
        assert_eq!((seq, payload, whole), (LOCAL_SEQ + 9, b"six".to_vec(), true));
    }

    #[test]
    fn frame_partly_acked_frame_retransmits_tail_copy() {
        let source = crate::tests::tx_test_source(8);
        let mut s = frame_socket(8, 4, source.clone());
        assert!(s.send_frame(owned_frame(&source, b"abcd")).is_ok());
        let _ = emit_frame_segment(&mut s);
        ack_frame_bytes(&mut s, 2);
        s.pending_fast_retransmit = true;
        let (_, _, payload, whole) = emit_frame_segment(&mut s);
        assert_eq!(payload, b"cd");
        assert!(!whole);
    }

    #[test]
    fn frame_rto_resends_whole_frame() {
        let source = crate::tests::tx_test_source(8);
        let mut s = frame_socket(8, 4, source.clone());
        assert!(s.send_frame(owned_frame(&source, b"abcd")).is_ok());
        assert!(emit_frame_segment(&mut s).3);
        s.cx.set_now(Instant::from_millis(300));
        let (_, _, payload, whole) = emit_frame_segment(&mut s);
        assert_eq!(payload, b"abcd");
        assert!(whole);
    }

    #[test]
    fn frame_fast_retransmit_head_frame() {
        let source = crate::tests::tx_test_source(8);
        let mut s = frame_socket(8, 4, source.clone());
        assert!(s.send_frame(owned_frame(&source, b"abcd")).is_ok());
        let _ = emit_frame_segment(&mut s);
        s.pending_fast_retransmit = true;
        let (_, seq, payload, whole) = emit_frame_segment(&mut s);
        assert_eq!((seq, payload), (LOCAL_SEQ + 1, b"abcd".to_vec()));
        assert!(whole);
    }

    #[test]
    fn frame_full_unique_frames_send_zero_copy_without_egress_between_writes() {
        let source = crate::tests::tx_test_source(4);
        let mut s = frame_socket(12, 4, source.clone());
        for bytes in [b"abcd", b"efgh", b"ijkl"] {
            assert!(s.send_frame(owned_frame(&source, bytes)).is_ok());
        }
        for (offset, expected) in [(0, b"abcd"), (4, b"efgh"), (8, b"ijkl")] {
            let (_, seq, payload, whole) = emit_frame_segment(&mut s);
            assert_eq!((seq, payload), (LOCAL_SEQ + 1 + offset, expected.to_vec()));
            assert!(whole);
        }
    }

    #[test]
    fn frame_seq_wrap_across_frames() {
        let source = crate::tests::tx_test_source(8);
        let mut s = frame_socket(8, 2, source.clone());
        let start = TcpSeqNumber(i32::MAX - 1);
        s.local_seq_no = start;
        s.remote_last_seq = start;
        s.remote_max_seq = start;
        assert!(s.send_frame(owned_frame(&source, b"ab")).is_ok());
        assert!(s.send_frame(owned_frame(&source, b"cd")).is_ok());
        assert_eq!(emit_frame_segment(&mut s).1, start);
        assert_eq!(emit_frame_segment(&mut s).1, start + 2);
    }

    #[test]
    fn frame_reset_releases_queue() {
        let alloc = TxPool::new(8);
        let source = TxSource::new(alloc.clone());
        let mut s = frame_socket(8, 4, source.clone());
        assert!(s.send_frame(owned_frame(&source, b"abcd")).is_ok());
        assert_eq!(alloc.live(), 1);
        s.reset();
        assert_eq!((s.send_queue(), alloc.live()), (0, 0));
    }

    fn socket_fin_wait_1() -> TestSocket {
        let mut s = socket_established();
        s.state = State::FinWait1;
        s
    }

    fn socket_fin_wait_2() -> TestSocket {
        let mut s = socket_fin_wait_1();
        s.state = State::FinWait2;
        s.local_seq_no = LOCAL_SEQ + 1 + 1;
        s.bytes_acked = 2;
        s.remote_last_seq = LOCAL_SEQ + 1 + 1;
        s.remote_max_seq = LOCAL_SEQ + 1 + 1;
        s
    }

    /// A listener takes a SYN and the peer never answers: the SYN-ACK goes out once and is
    /// retransmitted `SYNACK_RETRIES` times at the 300 ms-based backoff deadlines, then the
    /// socket listens again without sending anything. Returns the time of the give-up.
    fn syn_received_given_up(s: &mut TestSocket) -> Instant {
        s.socket.listen(LISTEN_END).unwrap();
        let syn_ack = RECV_TEMPL.syn().seq(LOCAL_SEQ).ack(REMOTE_SEQ + 1).mss(BASE_MSS);
        send(s, Instant::ZERO, &SEND_TEMPL.syn().seq(REMOTE_SEQ).no_ack());
        recv(s, Instant::ZERO, |reply| assert_eq!(reply, Ok(syn_ack)));
        let deadlines = [300, 900, 2100, 4500, 9300];
        assert_eq!(deadlines.len() as u32, SYNACK_RETRIES);
        for (expiry, at) in (1..).zip(deadlines) {
            recv_nothing(s, Instant::from_millis(at - 1));
            recv(s, Instant::from_millis(at), |reply| assert_eq!(reply, Ok(syn_ack)));
            assert_eq!(s.rto_backoff, expiry);
            assert_eq!(s.state(), State::SynReceived);
            assert_eq!(s.remote_endpoint(), Some(REMOTE_END));
        }
        let give_up = Instant::from_millis(18_900);
        assert_eq!(s.timer, Timer::Retransmit { expires_at: give_up });
        recv_nothing(s, give_up - Duration::from_micros(1));
        assert_eq!(s.state(), State::SynReceived);
        recv_nothing(s, give_up);
        assert_eq!(s.state(), State::Listen);
        assert_eq!(s.listen_endpoint(), LISTEN_END);
        assert_eq!(s.tuple, None);
        assert_eq!(s.rto_backoff, 0);
        assert!(s.timer.is_idle());
        recv_nothing(s, give_up + Duration::from_secs(60));
        give_up
    }

    #[test]
    fn syn_received_gives_up_after_synack_retries_and_listens() {
        let mut s = socket();
        syn_received_given_up(&mut s);
    }

    #[test]
    fn orphan_established_sends_fin() {
        let mut s = socket_established();
        assert!(!s.orphaned);
        s.orphan(Instant::ZERO);
        assert!(s.orphaned);
        assert_eq!(s.state(), State::FinWait1);
        recv(&mut s, Instant::ZERO, |reply| {
            let reply = reply.unwrap();
            assert_eq!(reply.control, TcpControl::Fin);
            assert_eq!(reply.seq_number, LOCAL_SEQ + 1);
            assert!(reply.payload.is_empty());
        });
        recv_nothing(&mut s, Instant::ZERO);
    }

    #[test]
    fn orphan_unread_data_sends_one_rst() {
        for state in [State::SynReceived, State::Established, State::FinWait1,
                      State::FinWait2, State::CloseWait, State::Closing, State::LastAck]
        {
            let mut s = socket_established();
            send!(s, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(b"unread"));
            assert_eq!(s.recv_queue(), 6);
            s.state = state;
            s.orphan(Instant::ZERO);
            assert_eq!(s.state(), State::Closed);
            assert_eq!(s.recv_queue(), 0);
            assert_eq!(s.remote_endpoint(), Some(REMOTE_END));
            recv(&mut s, Instant::ZERO, |reply| {
                assert_eq!(reply.unwrap().control, TcpControl::Rst);
            });
            assert_eq!(s.remote_endpoint(), None);
            recv_nothing(&mut s, Instant::ZERO);
        }
    }

    #[test]
    fn orphan_fin_wait_2_peer_fin_uses_time_wait_delay() {
        let mut s = socket_fin_wait_2();
        s.orphan(Instant::from_millis(100));
        send!(s, time 200, SEND_TEMPL.fin().seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 2));
        assert_eq!(s.state(), State::TimeWait);
        assert_eq!(s.timer.poll_at(), PollAt::Time(Instant::from_millis(10_200)));
        recv(&mut s, Instant::from_millis(200), |reply| {
            let reply = reply.unwrap();
            assert_eq!(reply.control, TcpControl::None);
            assert_eq!(reply.ack_number, Some(REMOTE_SEQ + 2));
        });
        recv_nothing(&mut s, Instant::from_millis(10_199));
        assert_eq!(s.state(), State::TimeWait);
        recv_nothing(&mut s, Instant::from_millis(10_200));
        assert_eq!(s.state(), State::Closed);
        assert_eq!(s.remote_endpoint(), None);
    }

    fn socket_time_wait(from_closing: bool) -> TestSocket {
        let mut s = socket_fin_wait_2();
        s.state = State::TimeWait;
        s.remote_seq_no = REMOTE_SEQ + 1 + 1;
        if from_closing {
            s.remote_last_ack = Some(REMOTE_SEQ + 1 + 1);
        }
        s.timer = Timer::Close {
            expires_at: Instant::from_secs(1) + CLOSE_DELAY,
        };
        s
    }

    fn socket_close_wait() -> TestSocket {
        let mut s = socket_established();
        s.state = State::CloseWait;
        s.remote_seq_no = REMOTE_SEQ + 1 + 1;
        s.remote_last_ack = Some(REMOTE_SEQ + 1 + 1);
        s
    }

    fn socket_last_ack() -> TestSocket {
        let mut s = socket_close_wait();
        s.state = State::LastAck;
        s
    }

    fn socket_recved() -> TestSocket {
        let mut s = socket_established();
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(&b"abcdef"[..])
        );
        recv!(
            s,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1 + 6).win(64)]
        );
        s
    }

    // =========================================================================================//
    // Tests for the CLOSED state.
    // =========================================================================================//
    #[test]
    fn test_closed_reject() {
        let mut s = socket();
        assert_eq!(s.state, State::Closed);

        let tcp_repr = SEND_TEMPL.syn();
        assert!(!s.socket.accepts(&mut s.cx, &SEND_IP_TEMPL, &tcp_repr));
    }

    // =========================================================================================//
    // Tests for the LISTEN state.
    // =========================================================================================//
    fn socket_listen() -> TestSocket {
        let mut s = socket();
        s.state = State::Listen;
        s.listen_endpoint = LISTEN_END;
        s
    }

    #[test]
    fn test_listen_sack_option() {
        let mut s = socket_listen();
        send!(
            s,
            SEND_TEMPL.syn().seq(REMOTE_SEQ).no_ack().sack_perm(false)
        );
        assert!(!s.remote_has_sack);
        recv!(
            s,
            [RECV_TEMPL.syn().seq(LOCAL_SEQ).ack(REMOTE_SEQ + 1).mss(BASE_MSS)]
        );

        let mut s = socket_listen();
        send!(
            s,
            SEND_TEMPL.syn().seq(REMOTE_SEQ).no_ack().sack_perm(true)
        );
        assert!(s.remote_has_sack);
        recv!(
            s,
            [RECV_TEMPL.syn().seq(LOCAL_SEQ).ack(REMOTE_SEQ + 1).mss(BASE_MSS).sack_perm(true)]
        );
    }

    #[test]
    fn test_listen_syn_win_scale_buffers() {
        for (buffer_size, shift_amt) in &[
            (64, 0),
            (128, 0),
            (1024, 0),
            (65535, 0),
            (65536, 1),
            (65537, 1),
            (131071, 1),
            (131072, 2),
            (524287, 3),
            (524288, 4),
            (655350, 4),
            (1048576, 5),
            ((1 << 30) - 1, 14),
            (1 << 30, 14),
        ] {
            let mut s = socket_with_buffer_sizes(64, *buffer_size);
            s.state = State::Listen;
            s.listen_endpoint = LISTEN_END;
            assert_eq!(s.remote_win_shift, *shift_amt);
            send!(
                s,
                SEND_TEMPL.syn().seq(REMOTE_SEQ).no_ack().wscale(0)
            );
            assert_eq!(s.remote_win_shift, *shift_amt);
            recv!(
                s,
                [RECV_TEMPL
                    .syn()
                    .seq(LOCAL_SEQ)
                    .ack(REMOTE_SEQ + 1)
                    .mss(BASE_MSS)
                    .wscale(*shift_amt)
                    .win(u16::try_from(*buffer_size).unwrap_or(u16::MAX))]
            );
        }
    }

    #[test]
    fn test_listen_sanity() {
        let mut s = socket();
        s.listen(LOCAL_PORT).unwrap();
        sanity!(s, socket_listen());
    }

    #[test]
    fn test_listen_validation() {
        let mut s = socket();
        assert_eq!(s.listen(0), Err(ListenError::Unaddressable));
    }

    // =========================================================================================//
    // Tests for the SYN-RECEIVED state.
    // =========================================================================================//

    #[test]
    fn test_syn_received_duplicate_syn_resends_identical_syn_ack() {
        for seq in [REMOTE_SEQ, TcpSeqNumber(-1)] {
            let mut s = socket_listen();
            // No RTT sample is possible here, so the base RTO stays 300 ms.
            let syn = SEND_TEMPL.syn().seq(seq).no_ack().wscale(2).sack_perm(true);
            send!(s, syn);
            let syn_ack = RECV_TEMPL.syn().seq(LOCAL_SEQ).ack(seq + 1).mss(BASE_MSS).wscale(0)
                .sack_perm(true);
            recv!(s, [syn_ack.clone()]);
            send!(s, syn);
            recv!(s, [syn_ack.clone()]);
            send!(s, syn);
            recv_nothing!(s);
            recv_nothing!(s, time 299);
            recv!(s, time 300, [syn_ack.clone()]);
            send!(s, time 499, syn);
            recv_nothing!(s, time 499);
            send!(s, time 500, syn);
            recv!(s, time 500, [syn_ack]);
            assert_eq!(s.state, State::SynReceived);
        }
    }

    #[test]
    fn test_syn_received_ack() {
        let mut s = socket_syn_received();
        recv!(
            s,
            [RECV_TEMPL.syn().seq(LOCAL_SEQ).ack(REMOTE_SEQ + 1).mss(BASE_MSS)]
        );
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1)
        );
        assert_eq!(s.state, State::Established);
        sanity!(s, socket_established());
    }

    /// A listener whose SYN-RECEIVED ends in an RST serves the next client as a fresh
    /// listener: window scale is negotiated again and the previous client's MSS is
    /// forgotten.
    #[test]
    fn test_syn_received_rst_then_syn_renegotiates() {
        let mut s = socket_with_buffer_sizes(64, 131072);
        s.socket.listen(LISTEN_END).unwrap();
        send!(
            s,
            SEND_TEMPL.syn().seq(REMOTE_SEQ).no_ack().mss(600)
        );
        recv!(
            s,
            [RECV_TEMPL
                .syn()
                .seq(LOCAL_SEQ)
                .ack(REMOTE_SEQ + 1)
                .mss(BASE_MSS)
                .win(65535)]
        );
        send!(
            s,
            SEND_TEMPL.rst().seq(REMOTE_SEQ + 1).no_ack()
        );
        assert_eq!(s.state, State::Listen);

        send!(
            s,
            SEND_TEMPL.syn().seq(REMOTE_SEQ).no_ack().wscale(7)
        );
        recv!(
            s,
            [RECV_TEMPL
                .syn()
                .seq(LOCAL_SEQ)
                .ack(REMOTE_SEQ + 1)
                .mss(BASE_MSS)
                .win(65535)
                .wscale(2)]
        );
        assert_eq!(usize::from(s.remote_mss), DEFAULT_MSS);
    }

    #[test]
    fn window_scale_14_max_window_fits() {
        const WINDOW: usize = 1_073_725_440;
        let mut s = socket_with_buffer_sizes(WINDOW + 1, 64);
        s.set_initial_window(WINDOW + 1);
        s.listen(LISTEN_END).unwrap();
        send!(s, SEND_TEMPL.syn().seq(REMOTE_SEQ).no_ack().win(65535).wscale(14).mss(BASE_MSS));
        assert_eq!(s.remote_win_len, 65535);
        recv(&mut s, Instant::ZERO, |result| {
            assert_eq!(result.unwrap().control, TcpControl::Syn);
        });
        send!(s, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(65535));
        assert_eq!(s.state, State::Established);
        assert_eq!(s.remote_win_len as usize, WINDOW);
        assert_eq!(s.max_snd_wnd as usize, WINDOW);
        assert_eq!(s.send_slice(&vec![0; WINDOW + 1]), Ok(WINDOW + 1));
        let mut sent = 0;
        while sent < WINDOW {
            recv(&mut s, Instant::ZERO, |result| {
                let repr = result.unwrap();
                assert_eq!(repr.seq_number, LOCAL_SEQ + 1 + sent);
                assert_eq!(repr.payload.len(), (WINDOW - sent).min(usize::from(BASE_MSS)));
                sent += repr.payload.len();
            });
        }
        assert_eq!(sent, WINDOW);
        assert_eq!(s.flight_size(), WINDOW);
        assert!(s.cwnd_remaining() > 0);
        assert!(!s.socket.seq_to_transmit());
        recv_nothing!(s);
    }

    #[test]
    fn fresh_connection_sends_up_to_min_peer_window_and_initial_window() {
        for (window, scale, initial, expected) in [
            (32768, 0, None, 32768),
            (32768, 6, None, 1_048_576),
            (32768, 0, Some(3000), 3000),
        ] {
            let mut s = socket_with_buffer_sizes(2_097_152, 8192);
            if let Some(bytes) = initial {
                s.set_initial_window(bytes);
            }
            s.socket.listen(LISTEN_END).unwrap();
            send!(s, SEND_TEMPL.syn().seq(REMOTE_SEQ).no_ack().win(window).wscale(scale)
                .mss(BASE_MSS));
            recv(&mut s, Instant::ZERO, |result| {
                assert_eq!(result.unwrap().control, TcpControl::Syn);
            });
            send!(s, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(window));
            assert_eq!(s.send_slice(&vec![0; 2_097_152]), Ok(2_097_152));
            let mut sent = 0;
            loop {
                let mut len = 0;
                s.socket
                    .dispatch(&mut s.cx, |_, _, (_, repr, frame)| {
                        let repr = frame_payload(repr, &frame);
                        assert_eq!(repr.seq_number, LOCAL_SEQ + 1 + sent);
                        len = repr.payload.len();
                        assert_eq!(len, (expected - sent).min(BASE_MSS as usize));
                        (Ok::<(), ()>(()), frame.map(OwnedFrame::freeze))
                    })
                    .unwrap();
                if len == 0 {
                    break;
                }
                sent += len;
            }
            assert_eq!(sent, expected);
            recv_nothing!(s);
        }
    }

    #[test]
    fn peer_window_limits_flight_without_reducing_initial_cwnd() {
        const WINDOW: usize = 65536;
        const INITIAL: usize = 1_048_576;
        let mut s = socket_with_buffer_sizes(2_097_152, 8192);
        s.listen(LISTEN_END).unwrap();
        send!(s, SEND_TEMPL.syn().seq(REMOTE_SEQ).no_ack().win(1024).wscale(6).mss(BASE_MSS));
        recv(&mut s, Instant::ZERO, |result| {
            assert_eq!(result.unwrap().control, TcpControl::Syn);
        });
        send!(s, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(1024));
        assert_eq!(s.state(), State::Established);
        assert_eq!(s.congestion_window(), INITIAL);
        assert_eq!(s.remote_win_len as usize, WINDOW);
        assert_eq!(s.send_slice(&vec![0; 2_097_152]), Ok(2_097_152));
        assert_eq!(flight(&mut s, 0), WINDOW);
        assert_eq!(s.flight_size(), WINDOW);
        let mut prior = 0;
        for acked in [usize::from(BASE_MSS), 2 * usize::from(BASE_MSS), WINDOW] {
            send!(s, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1 + acked).win(1024));
            assert_eq!(s.congestion_window(), INITIAL);
            assert_eq!(s.flight_size(), WINDOW - (acked - prior));
            assert_eq!(flight(&mut s, 0), acked - prior);
            assert_eq!(s.flight_size(), WINDOW);
            assert!(!s.socket.seq_to_transmit());
            recv_nothing!(s);
            prior = acked;
        }
        send!(s, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1 + WINDOW).win(32768));
        assert_eq!(s.congestion_window(), INITIAL);
        assert_eq!(s.remote_win_len as usize, 2_097_152);
        send!(s, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1 + WINDOW + usize::from(BASE_MSS))
            .win(32768));
        assert_eq!(s.congestion_window(), INITIAL + usize::from(BASE_MSS));
    }

    /// Payload bytes of the segments `dispatch` sends at `time` until it sends no more data.
    fn flight(s: &mut TestSocket, time: i64) -> usize {
        s.cx.set_now(Instant::from_millis(time));
        let mut total = 0;
        loop {
            let mut len = 0;
            s.socket
                .dispatch(&mut s.cx, |_, _, (_, repr, frame)| {
                    let repr = frame_payload(repr, &frame);
                    len = repr.payload.len();
                    (Ok::<(), ()>(()), frame.map(OwnedFrame::freeze))
                })
                .unwrap();
            if len == 0 {
                return total;
            }
            total += len;
        }
    }

    /// A socket that connects again sends a fresh SYN with its original option offers.
    #[test]
    fn test_reconnect_syn_starts_fresh_connection() {
        let mut s = socket();
        let syn = RECV_TEMPL.syn().seq(LOCAL_SEQ).no_ack().mss(BASE_MSS).wscale(0).sack_perm(true);
        s.socket
            .connect(&mut s.cx, REMOTE_END, LOCAL_END.port)
            .unwrap();
        recv!(s, [syn]);
        send!(
            s,
            SEND_TEMPL.syn().seq(REMOTE_SEQ).ack(LOCAL_SEQ + 1).mss(BASE_MSS)
        );
        assert_eq!(s.state, State::Established);
        send!(
            s,
            SEND_TEMPL.rst().seq(REMOTE_SEQ + 1).no_ack()
        );
        assert_eq!(s.state, State::Closed);

        s.socket
            .connect(&mut s.cx, REMOTE_END, LOCAL_END.port)
            .unwrap();
        recv!(s, [syn]);
    }

    /// listen() after a connection leaves no per-connection state from it: the dup-ACK
    /// tracking, the pending fast retransmit, and the SACK state.
    #[test]
    fn test_listen_after_connection_clears_connection_state() {
        let mut s = socket_established();
        s.remote_has_sack = true;
        s.send_slice(b"abc").unwrap();
        recv!(
            s,
            time 0,
            Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1).data(&b"abc"[..]))
        );
        // Data then two duplicate ACKs.
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(&b"x"[..])
        );
        for _ in 0..2 {
            send!(
                s,
                SEND_TEMPL.seq(REMOTE_SEQ + 1 + 1).ack(LOCAL_SEQ + 1)
            );
        }
        assert_eq!(s.local_rx_dup_acks, 2);
        assert_eq!(s.local_rx_last_ack(), Some(LOCAL_SEQ + 1));
        assert!(s.local_rx_last_seq().is_some());
        // Set directly: however it was left pending, the next connection must not start
        // with a fast retransmit.
        s.pending_fast_retransmit = true;
        send!(
            s,
            SEND_TEMPL.rst().seq(REMOTE_SEQ + 1 + 1).no_ack()
        );
        assert_eq!(s.state, State::Closed);

        s.socket.listen(LISTEN_END).unwrap();
        assert_eq!(s.local_rx_dup_acks, 0);
        assert_eq!(s.local_rx_last_ack(), None);
        assert_eq!(s.local_rx_last_seq(), None);
        assert!(!s.pending_fast_retransmit);
        assert!(!s.remote_has_sack);
    }

    /// Accepts a connection whose SYN carries `mss` (None: no MSS option) and
    /// queues `len` bytes, peer window 65535, with a configured initial window.
    fn accept_with_mss(mss: Option<u16>, len: usize, initial_window: usize) -> TestSocket {
        let mut s = socket_with_buffer_sizes(16384, 4096);
        s.set_initial_window(initial_window);
        s.socket.listen(LISTEN_END).unwrap();
        send!(
            s,
            SEND_TEMPL.syn().seq(REMOTE_SEQ).no_ack().win(65535).mss_opt(mss)
        );
        recv!(
            s,
            Ok(RECV_TEMPL
                .syn()
                .seq(LOCAL_SEQ)
                .ack(REMOTE_SEQ + 1)
                .mss(BASE_MSS)
                .win(4096))
        );
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(65535)
        );
        assert_eq!(s.state, State::Established);
        assert_eq!(s.send_slice(&vec![0; len]), Ok(len));
        s
    }

    /// Slow start credits all acknowledged bytes even when the peer MSS exceeds ours.
    #[test]
    fn cubic_grows_by_acknowledged_bytes_with_larger_peer_mss() {
        let mut s = accept_with_mss(Some(8960), 16384, 2048);
        assert_eq!(flight(&mut s, 0), 2048);
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1 + 2048).win(65535)
        );
        assert_eq!(flight(&mut s, 0), 4096);
    }

    /// After an RTO, Cubic's window is one segment of our send size (1460), whatever the
    /// peer's larger MSS (8960).
    #[test]
    fn rto_cwnd_is_effective_mss() {
        let mut s = accept_with_mss(Some(8960), 4096, 2048);
        assert_eq!(flight(&mut s, 0), 2048);
        assert_eq!(flight(&mut s, 300), BASE_MSS as usize);
    }

    #[test]
    fn cubic_loss_uses_seventy_percent_of_flight() {
        for (initial, threshold) in [(12000, 8400), (2048, 2920)] {
            let mut s = accept_with_mss(Some(BASE_MSS), 16384, initial);
            assert_eq!(flight(&mut s, 0), initial);
            let ack = SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(65535);
            for _ in 0..3 {
                send!(s, ack);
            }
            recv(&mut s, Instant::ZERO, |result| {
                let repr = result.unwrap();
                assert_eq!(repr.seq_number, LOCAL_SEQ + 1);
                assert_eq!(repr.payload.len(), BASE_MSS as usize);
            });
            assert_eq!(
                s.congestion_controller.window(),
                threshold + 3 * BASE_MSS as usize
            );
            send!(s, ack.ack(LOCAL_SEQ + 1 + initial));
            assert_eq!(s.congestion_controller.window(), threshold);
        }
    }

    #[test]
    fn cubic_idle_preserves_window() {
        let mut s = accept_with_mss(Some(BASE_MSS), 4096, 4096);
        assert_eq!(flight(&mut s, 0), 4096);
        send!(s, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1 + 4096).win(65535));
        assert_eq!(s.congestion_controller.window(), 8192);
        assert_eq!(s.send_queue(), 0);
        recv_nothing!(s, time 10000);
        s.send_slice(&[0; 8192]).unwrap();
        assert_eq!(flight(&mut s, 10000), 8192);
        assert_eq!(s.congestion_controller.window(), 8192);
    }

    #[test]
    fn handshake_rto_active_restarts_slow_start() {
        for peer_mss in [None, Some(536), Some(1024), Some(8960)] {
            let mut s = socket_with_buffer_sizes(8192, 8192);
            s.socket
                .connect(&mut s.cx, REMOTE_END, LOCAL_END.port)
                .unwrap();
            for time in [0, 300] {
                recv(&mut s, Instant::from_millis(time), |result| {
                    let repr = result.unwrap();
                    assert_eq!(repr.control, TcpControl::Syn);
                    assert_eq!(repr.seq_number, LOCAL_SEQ);
                    assert!(repr.payload.is_empty());
                });
            }
            send!(s, time 300, SEND_TEMPL.syn().seq(REMOTE_SEQ).ack(LOCAL_SEQ + 1).win(65535)
                .mss_opt(peer_mss));
            assert_eq!(s.state(), State::Established);
            let mss = peer_mss.unwrap_or(DEFAULT_MSS as u16).min(BASE_MSS) as usize;
            s.congestion_controller.assert_handshake_restart(mss);
            recv(&mut s, Instant::from_millis(300), |result| {
                let repr = result.unwrap();
                assert_eq!(repr.control, TcpControl::None);
                assert!(repr.payload.is_empty());
            });
            assert_eq!(s.send_slice(&[0; 8192]), Ok(8192));
            recv(&mut s, Instant::from_millis(300), |result| {
                let repr = result.unwrap();
                assert_eq!(repr.seq_number, LOCAL_SEQ + 1);
                assert_eq!(repr.payload.len(), mss);
            });
            recv_nothing!(s, time 300);
            assert_eq!(s.congestion_controller.window(), mss);
            send!(s, time 300, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1 + mss).win(65535));
            assert_eq!(s.congestion_controller.window(), 2 * mss);
            assert_eq!(flight(&mut s, 300), 2 * mss);
        }
    }

    #[test]
    fn handshake_rto_passive_restarts_slow_start() {
        for peer_mss in [None, Some(536), Some(1024), Some(8960)] {
            let mut s = socket_with_buffer_sizes(8192, 8192);
            s.listen(LISTEN_END).unwrap();
            send!(s, SEND_TEMPL.syn().seq(REMOTE_SEQ).no_ack().win(65535).mss_opt(peer_mss));
            assert_eq!(s.state(), State::SynReceived);
            for time in [0, 300] {
                recv(&mut s, Instant::from_millis(time), |result| {
                    let repr = result.unwrap();
                    assert_eq!(repr.control, TcpControl::Syn);
                    assert_eq!(repr.seq_number, LOCAL_SEQ);
                    assert_eq!(repr.ack_number, Some(REMOTE_SEQ + 1));
                    assert!(repr.payload.is_empty());
                });
            }
            assert_eq!(s.loss_events(), 1);
            assert_eq!(s.retransmits(), 1);
            send!(s, time 300, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(65535));
            assert_eq!(s.state(), State::Established);
            let mss = peer_mss.unwrap_or(DEFAULT_MSS as u16).min(BASE_MSS) as usize;
            s.congestion_controller.assert_handshake_restart(mss);
            assert_eq!(s.send_slice(&[0; 8192]), Ok(8192));
            assert_eq!(flight(&mut s, 300), mss);
            send!(s, time 300, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1 + mss).win(65535));
            assert_eq!(s.congestion_window(), 2 * mss);
            assert_eq!(flight(&mut s, 300), 2 * mss);
        }
    }

    #[test]
    fn set_initial_window_persists_across_reconnect() {
        let mut s = socket_with_buffer_sizes(8192, 8192);
        s.set_initial_window(3000);
        for _ in 0..2 {
            s.socket
                .connect(&mut s.cx, REMOTE_END, LOCAL_END.port)
                .unwrap();
            recv(&mut s, Instant::ZERO, |result| {
                assert_eq!(result.unwrap().control, TcpControl::Syn);
            });
            send!(s, SEND_TEMPL.syn().seq(REMOTE_SEQ).ack(LOCAL_SEQ + 1).win(65535).mss(BASE_MSS));
            recv(&mut s, Instant::ZERO, |result| {
                assert!(result.unwrap().payload.is_empty());
            });
            s.send_slice(&[0; 8192]).unwrap();
            assert_eq!(flight(&mut s, 0), 3000);
            send!(s, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1 + 3000).win(65535));
            assert_eq!(s.congestion_controller.window(), 6000);
            send!(s, SEND_TEMPL.rst().seq(REMOTE_SEQ + 1).no_ack());
            assert_eq!(s.state(), State::Closed);
        }
    }

    // =========================================================================================//
    // Tests for the SYN-SENT state.
    // =========================================================================================//

    #[test]
    fn test_connect_validation() {
        let mut s = socket();
        assert_eq!(
            s.socket
                .connect(&mut s.cx, REMOTE_END, (IpvXAddress::UNSPECIFIED, 0)),
            Err(ConnectError::Unaddressable)
        );
        assert_eq!(
            s.socket
                .connect(&mut s.cx, REMOTE_END, (IpvXAddress::UNSPECIFIED, 1024)),
            Err(ConnectError::Unaddressable)
        );
        assert_eq!(
            s.socket
                .connect(&mut s.cx, (IpvXAddress::UNSPECIFIED, 0), LOCAL_END),
            Err(ConnectError::Unaddressable)
        );
        s.socket
            .connect(&mut s.cx, REMOTE_END, LOCAL_END)
            .expect("Connect failed with valid parameters");
        assert_eq!(s.tuple, Some(TUPLE));
    }

    #[test]
    fn test_connect() {
        let mut s = socket();
        s.local_seq_no = LOCAL_SEQ;
        s.socket
            .connect(&mut s.cx, REMOTE_END, LOCAL_END.port)
            .unwrap();
        assert_eq!(s.tuple, Some(TUPLE));
        recv!(
            s,
            [RECV_TEMPL.syn().seq(LOCAL_SEQ).no_ack().mss(BASE_MSS).wscale(0).sack_perm(true)]
        );
        send!(
            s,
            SEND_TEMPL.syn().seq(REMOTE_SEQ).ack(LOCAL_SEQ + 1).mss(BASE_MSS - 80).wscale(0)
        );
        assert_eq!(s.tuple, Some(TUPLE));
    }

    #[test]
    fn test_syn_sent_syn_ack() {
        let mut s = socket_syn_sent();
        recv!(
            s,
            [RECV_TEMPL.syn().seq(LOCAL_SEQ).no_ack().mss(BASE_MSS).wscale(0).sack_perm(true)]
        );
        send!(
            s,
            SEND_TEMPL.syn().seq(REMOTE_SEQ).ack(LOCAL_SEQ + 1).mss(BASE_MSS - 80).wscale(0)
        );
        recv!(
            s,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1)]
        );
        recv_nothing!(s, time 1000);
        assert_eq!(s.state, State::Established);
        assert_eq!(s.remote_win_seq, REMOTE_SEQ);
        sanity!(s, socket_established());
    }

    #[test]
    fn test_syn_sent_rst() {
        let mut s = socket_syn_sent();
        send!(
            s,
            SEND_TEMPL.rst().seq(REMOTE_SEQ).ack(LOCAL_SEQ + 1)
        );
        assert_eq!(s.state, State::Closed);
        assert!(s.reset_by_peer());
    }

    #[test]
    fn test_syn_sent_sack_option() {
        let mut s = socket_syn_sent();
        recv!(
            s,
            [RECV_TEMPL.syn().seq(LOCAL_SEQ).no_ack().mss(BASE_MSS).wscale(0).sack_perm(true)]
        );
        send!(
            s,
            SEND_TEMPL.syn().seq(REMOTE_SEQ).ack(LOCAL_SEQ + 1).mss(BASE_MSS - 80).wscale(0)
                .sack_perm(true)
        );
        assert!(s.remote_has_sack);

        let mut s = socket_syn_sent();
        recv!(
            s,
            [RECV_TEMPL.syn().seq(LOCAL_SEQ).no_ack().mss(BASE_MSS).wscale(0).sack_perm(true)]
        );
        send!(
            s,
            SEND_TEMPL.syn().seq(REMOTE_SEQ).ack(LOCAL_SEQ + 1).mss(BASE_MSS - 80).wscale(0)
                .sack_perm(false)
        );
        assert!(!s.remote_has_sack);
    }

    #[test]
    fn test_syn_sent_syn_ack_window_scaling() {
        let mut s = socket_syn_sent();
        recv!(
            s,
            [RECV_TEMPL.syn().seq(LOCAL_SEQ).no_ack().mss(BASE_MSS).wscale(0).sack_perm(true)]
        );
        send!(
            s,
            SEND_TEMPL.syn().seq(REMOTE_SEQ).ack(LOCAL_SEQ + 1).mss(BASE_MSS - 80).wscale(7).win(42)
        );
        assert_eq!(s.state, State::Established);
        assert_eq!(s.remote_win_scale, Some(7));
        // scaling does NOT apply to the window value in SYN packets
        assert_eq!(s.remote_win_len, 42);
    }

    // =========================================================================================//
    // Tests for the ESTABLISHED state.
    // =========================================================================================//

    #[test]
    fn test_rx_payload_held_without_copy() {
        let mut s = socket_established();
        let frame = RxBuf::from_vec(b"abc".to_vec());
        let pointer = frame.as_slice().as_ptr();
        assert_eq!(
            send_frame(
                &mut s,
                Instant::ZERO,
                &SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(b"abc"),
                frame
            ),
            None
        );
        assert_eq!(s.recv_queue(), 3);
        {
            let frame = s.recv().unwrap().unwrap();
            let bytes = frame.payload();
            assert_eq!(bytes, b"abc");
            assert_eq!(bytes.as_ptr(), pointer);
        }
    }

    #[test]
    fn cloned_received_frame_keeps_storage_until_final_release() {
        let mut s = socket_established();
        let releases = std::rc::Rc::new(core::cell::Cell::new(0));
        let frame = RxBuf::counted_frame(b"abc".to_vec(), 0, releases.clone());
        send_frame(
            &mut s, Instant::ZERO,
            &SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(b"abc"), frame,
        );
        let frame = s.recv().unwrap().unwrap().into_frame().freeze();
        // Keep the survivor out of unwinding drops when testing an early-free mutation.
        let clone = core::mem::ManuallyDrop::new(frame.clone().slice(1..3));
        drop(frame);
        assert_eq!(releases.get(), 0);
        drop(s);
        assert_eq!(&clone[..], b"bc");
        drop(core::mem::ManuallyDrop::into_inner(clone));
        assert_eq!(releases.get(), 1);
    }

    #[test]
    fn drain_returns_whole_frames_in_order() {
        let mut s = socket_established_with_buffer_sizes(64, 4096);
        let payloads = [vec![b'a'; 65], vec![b'b'; 90], vec![b'c'; 120]];
        let mut offset = 0;
        for payload in &payloads {
            receive_window_segment(&mut s, offset, payload);
            offset += payload.len();
        }
        let mut queued = offset;
        for payload in &payloads {
            let mut frame = s.recv().unwrap().unwrap();
            assert_eq!(frame.payload(), payload);
            queued -= payload.len();
            assert_eq!(s.recv_queue(), queued);
            frame.payload_mut().make_ascii_uppercase();
            assert!(frame.payload().iter().all(u8::is_ascii_uppercase));
        }
        assert!(s.recv().unwrap().is_none());
    }

    #[test]
    fn rst_closed_socket_reads_held_bytes() {
        let mut s = socket_established();
        let releases = std::rc::Rc::new(core::cell::Cell::new(0));
        assert_eq!(
            send_frame(
                &mut s,
                Instant::ZERO,
                &SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(b"abc"),
                RxBuf::counted_frame(b"abc".to_vec(), 0, releases.clone()),
            ),
            None
        );
        assert_eq!(s.rx_buffer.store.held(), 1);
        assert_eq!(releases.get(), 0);
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 4).ack(LOCAL_SEQ + 1).rst()
        );
        assert_eq!(s.state(), State::Closed);
        assert_eq!(s.rx_buffer.store.held(), 1);
        assert_eq!(releases.get(), 0);
        assert_eq!(
            s.recv().map(|frame| frame.unwrap().payload().to_vec()),
            Ok(b"abc".to_vec())
        );
        assert_eq!(s.recv_queue(), 0);
        assert_eq!(s.rx_buffer.store.held(), 0);
        assert_eq!(releases.get(), 1);
        drop(s);
        assert_eq!(releases.get(), 1);
    }

    #[test]
    fn test_established_recv() {
        let mut s = socket_established();
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(&b"abcdef"[..])
        );
        recv!(
            s,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1 + 6).win(64)]
        );
        assert_eq!(
            s.recv().map(|frame| frame.unwrap().payload().to_vec()),
            Ok(b"abcdef".to_vec())
        );
    }

    fn setup_rfc2018_cases(rx_len: usize) -> (TestSocket, Vec<u8>) {
        // This is a utility function used by the tests for RFC 2018 cases. It configures a socket
        // in a particular way suitable for those cases.
        //
        // RFC 2018: Assume the left window edge is 5000 and that the data transmitter sends [...]
        // segments, each containing 500 data bytes.
        let mut s = socket_established_with_buffer_sizes(4000, rx_len);
        // This peer advertises MSS 1460 and sends 500-byte segments.
        s.remote_mss = BASE_MSS;
        s.remote_has_sack = true;
        let window = u16::try_from(rx_len).unwrap();

        // create a segment that is 500 bytes long
        let mut segment: Vec<u8> = Vec::with_capacity(500);

        // move the last ack to 5000 by sending ten of them
        for _ in 0..50 {
            segment.extend_from_slice(b"abcdefghij")
        }
        for offset in (0..5000).step_by(500) {
            send!(
                s,
                SEND_TEMPL.seq(REMOTE_SEQ + 1 + offset).ack(LOCAL_SEQ + 1).data(&segment)
            );
            recv!(
                s,
                [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1 + offset + 500).win(window)]
            );
            let frame = s.recv().unwrap().unwrap();
            assert_eq!(frame.payload().len(), 500);
            assert_eq!(frame.payload(), segment.as_slice());
        }
        assert_eq!(s.remote_last_win_bytes, u32::from(window));
        (s, segment)
    }

    #[test]
    fn test_established_rfc2018_cases_with_larger_capacity() {
        let (mut s, segment) = setup_rfc2018_cases(16000);
        assert_eq!(s.recv_queue(), 0);
        s.remote_win_shift = 2;
        // The previous advertised window promises 14000 bytes.
        s.remote_last_win_bytes = 3500 << 2;
        assert_eq!(s.scaled_window(), 4000);
        check_rfc2018_cases(s, segment, 4000);
    }

    fn check_rfc2018_cases(mut s: TestSocket, segment: Vec<u8>, window_len: u16) {
        // RFC 2018:
        //
        // Case 2: The first segment is dropped but the remaining 7 are received.
        //
        // Upon receiving each of the last seven packets, the data receiver will return a TCP ACK
        // segment that acknowledges sequence number 5000 and contains a SACK option specifying one
        // block of queued data:
        //
        //   Triggering   ACK      Left Edge  Right Edge
        //   Segment
        //
        //   5000         (lost)
        //   5500         5000     5500       6000
        //   6000         5000     5500       6500
        //   6500         5000     5500       7000
        //   7000         5000     5500       7500
        //   7500         5000     5500       8000
        //   8000         5000     5500       8500
        //   8500         5000     5500       9000
        //
        for offset in (500..4000).step_by(500) {
            let retained = offset;
            send!(
                s,
                SEND_TEMPL.seq(REMOTE_SEQ + 1 + offset + 5000).ack(LOCAL_SEQ + 1).data(&segment),
                Some(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1 + 5000).win(window_len)
                    .sack([
                        Some((
                            REMOTE_SEQ.0 as u32 + 1 + 5500,
                            REMOTE_SEQ.0 as u32
                                + 1
                                + 5500
                                + retained as u32
                        )),
                        None,
                        None
                    ]))
            );
            assert_eq!(s.rx_refused_segments(), 0);
            assert_eq!(s.rx_buffer.store.held(), retained / 500);
            assert_eq!(s.rx_buffer.store.out_of_order_len(), retained);
        }
    }

    #[test]
    fn test_m11_six_out_of_order_segments_are_kept() {
        let mut s = socket_established_with_buffer_sizes(64, 65536);
        s.remote_has_sack = true;
        let bytes = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ";
        let first = receive_window_segment(&mut s, 0, &bytes[..2]);
        let ack_number = REMOTE_SEQ + 3;
        assert_eq!(first.ack_number, Some(ack_number));
        for index in 0..6 {
            let offset = 4 + index * 4;
            let reply = receive_window_segment(&mut s, offset, &bytes[offset..offset + 2]);
            assert_eq!(reply.ack_number, Some(ack_number));
            assert_eq!(s.recv_queue(), 2);
            assert_eq!(s.rx_buffer.store.out_of_order_len(), (index + 1) * 2,
                "out-of-order segment {} was not kept", index + 1);
            assert_eq!(s.rx_buffer.store.held(), index + 2);
            assert_eq!(s.rx_refused_segments(), 0);
        }
        for index in 0..6 {
            let offset = 2 + index * 4;
            let reply = receive_window_segment(&mut s, offset, &bytes[offset..offset + 2]);
            assert_eq!(reply.ack_number, Some(ack_number + (index + 1) * 4));
        }
        let received = drain_bytes(&mut s);
        assert_eq!(received.len(), bytes.len());
        assert_eq!(&received, bytes);
        assert_eq!(s.recv_queue(), 0);
        assert_eq!(s.rx_buffer.store.held(), 0);
    }

    // RFC 2883, Linux tcp_send_dupack/tcp_dsack_set: data entirely below RCV.NXT is
    // reported as the first SACK block.
    #[test]
    fn duplicate_segment_below_ack_gets_dsack_block() {
        let mut s = socket_recved();
        s.remote_has_sack = true;
        let reply = send(&mut s, Instant::ZERO, &SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1)
            .data(&b"abcdef"[..])).expect("duplicate segment must draw an immediate ACK");
        assert_eq!(reply.ack_number, Some(REMOTE_SEQ + 7));
        assert_eq!(reply.sack_ranges,
            [Some(((REMOTE_SEQ + 1).0 as u32, (REMOTE_SEQ + 7).0 as u32)), None, None]);
    }

    // RFC 2883 4.1.2: a duplicate of held out-of-order data is the D-SACK block, followed
    // by the held range that contains it.
    #[test]
    fn duplicate_of_held_out_of_order_data_gets_dsack_then_its_range() {
        let mut s = socket_established_with_buffer_sizes(64, 65536);
        s.remote_has_sack = true;
        let seq = REMOTE_SEQ + 1;
        let block = |l: usize, r: usize| Some(((seq + l).0 as u32, (seq + r).0 as u32));
        receive_window_segment(&mut s, 2, b"abcd");
        receive_window_segment(&mut s, 10, b"k");
        let reply = receive_window_segment(&mut s, 3, b"bc");
        assert_eq!(reply.ack_number, Some(seq));
        assert_eq!(reply.sack_ranges, [block(3, 5), block(2, 6), block(10, 11)]);
        assert_eq!(s.rx_buffer.store.held(), 2);
    }

    #[test]
    fn no_sack_blocks_without_negotiated_sack() {
        let mut s = socket_recved();
        assert!(!s.remote_has_sack);
        let reply = send(&mut s, Instant::ZERO, &SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1)
            .data(&b"abcdef"[..])).expect("duplicate segment must draw an immediate ACK");
        assert_eq!(reply.sack_ranges, [None; 3]);
        for offset in [8, 12, 8] {
            let reply = receive_window_segment(&mut s, offset, b"x");
            assert_eq!(reply.ack_number, Some(REMOTE_SEQ + 7));
            assert_eq!(reply.sack_ranges, [None; 3]);
        }
    }

    #[test]
    fn test_established_sliding_window_recv() {
        let mut s = socket_established();
        // Update our scaling parameters for a TCP with a scaled buffer.
        assert_eq!(s.rx_buffer.store.in_order_len(), 0);
        s.rx_buffer = RxBuffer::new(262143);
        s.remote_win_scale = Some(0);
        s.remote_last_win_bytes = 65535 << 2;
        s.remote_win_shift = 2;

        // Create a TCP segment that will mostly fill an IP frame.
        let mut segment: Vec<u8> = Vec::with_capacity(1400);
        for _ in 0..100 {
            segment.extend_from_slice(b"abcdefghijklmn")
        }
        assert_eq!(segment.len(), 1400);

        // Send the frame
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(&segment)
        );

        // Ensure that the received window size is shifted right by 2.
        recv!(
            s,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1 + 1400).win(65535)]
        );
    }

    #[test]
    fn test_established_send() {
        let mut s = socket_established();
        // First roundtrip after establishing.
        s.send_slice(b"abcdef").unwrap();
        recv!(
            s,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1).data(&b"abcdef"[..])]
        );
        assert_eq!(s.send_queue(), 6);
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1 + 6)
        );
        assert_eq!(s.send_queue(), 0);
        // Second roundtrip.
        s.send_slice(b"foobar").unwrap();
        recv!(
            s,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1 + 6).ack(REMOTE_SEQ + 1).data(&b"foobar"[..])]
        );
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1 + 6 + 6)
        );
        assert_eq!(s.send_queue(), 0);
    }

    #[test]
    fn test_established_send_buf_gt_win() {
        let mut data = [0; 32];
        for (i, elem) in data.iter_mut().enumerate() {
            *elem = i as u8
        }

        let mut s = socket_established();
        s.remote_win_len = 16;
        s.send_slice(&data[..]).unwrap();
        recv!(
            s,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1).data(&data[0..16])]
        );
    }

    #[test]
    fn test_established_send_window_shrink() {
        let mut s = socket_established();

        // 6 octets fit on the remote side's window, so we send them.
        s.send_slice(b"abcdef").unwrap();
        recv!(
            s,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1).data(&b"abcdef"[..])]
        );
        assert_eq!(s.send_queue(), 6);

        println!(
            "local_seq_no={} remote_win_len={} remote_last_seq={}",
            s.local_seq_no, s.remote_win_len, s.remote_last_seq
        );

        // - Peer doesn't ack them yet
        // - Sends data so we need to reply with an ACK
        // - ...AND and sends a window announcement that SHRINKS the window, so data we've
        //   previously sent is now outside the window. Yes, this is allowed by TCP.
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(3).data(&b"xyzxyz"[..])
        );
        assert_eq!(s.send_queue(), 6);

        println!(
            "local_seq_no={} remote_win_len={} remote_last_seq={}",
            s.local_seq_no, s.remote_win_len, s.remote_last_seq
        );

        // More data should not get sent since it doesn't fit in the window. The ACK
        // carries the shrunk window's right edge: the highest sequence number sent
        // is past it (Linux tcp_acceptable_seq).
        s.send_slice(b"foobar").unwrap();
        recv!(
            s,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1 + 3).ack(REMOTE_SEQ + 1 + 6).win(64)]
        );
    }

    #[test]
    fn test_established_send_wrap() {
        let mut s = socket_established();
        let local_seq_start = TcpSeqNumber(i32::MAX - 1);
        s.local_seq_no = local_seq_start + 1;
        s.remote_last_seq = local_seq_start + 1;
        s.remote_max_seq = local_seq_start + 1;
        s.send_slice(b"abc").unwrap();
        recv!(s, time 1000, Ok(RECV_TEMPL.seq(local_seq_start + 1).ack(REMOTE_SEQ + 1)
            .data(&b"abc"[..])));
    }

    #[test]
    fn test_old_ack_keeps_reordered_payload() {
        for (seq, old_distance) in [(LOCAL_SEQ + 1, 3), (TcpSeqNumber(1), 3)] {
            let mut s = socket_established();
            s.local_seq_no = seq;
            s.remote_last_seq = seq;
            s.remote_max_seq = seq;
            s.send_slice(b"xyz").unwrap();
            recv!(s, [RECV_TEMPL.seq(seq).ack(REMOTE_SEQ + 1).data(&b"xyz"[..])]);
            send!(s, SEND_TEMPL.seq(REMOTE_SEQ + 4).ack(seq + 3).win(400)
                .data(&b"def"[..]), Some(RECV_TEMPL.seq(seq + 3).ack(REMOTE_SEQ + 1)));
            let last_ack = s.local_rx_last_ack();
            let dup_acks = s.local_rx_dup_acks;
            send!(s, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(seq + 3 - old_distance).win(0)
                .data(&b"abc"[..]), Some(RECV_TEMPL.seq(seq + 3).ack(REMOTE_SEQ + 7).win(64)));
            assert_eq!(s.local_seq_no, seq + 3);
            assert_eq!(s.remote_win_len, 400);
            assert_eq!(s.remote_win_seq, REMOTE_SEQ + 4);
            assert_eq!(s.local_rx_last_ack(), last_ack);
            assert_eq!(s.local_rx_dup_acks, dup_acks);
            assert_eq!(
                s.remote_seq_no + s.rx_buffer.store.in_order_len(),
                REMOTE_SEQ + 7
            );
            let data = drain_bytes(&mut s);
            assert_eq!(data.len(), 6);
            assert_eq!(&data, b"abcdef");
        }
    }

    #[test]
    fn test_established_fin_after_missing() {
        let mut s = socket_established();
        send!(
            s,
            SEND_TEMPL.fin().seq(REMOTE_SEQ + 1 + 6).ack(LOCAL_SEQ + 1).data(&b"123456"[..]),
            Some(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1))
        );
        assert_eq!(s.state, State::Established);
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(&b"abcdef"[..]),
            Some(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1 + 6 + 6 + 1).win(64))
        );
        assert_eq!(s.state, State::CloseWait);
        assert!(s.rx_fin_received);
        assert_eq!(s.recv_queue(), 12);
    }

    #[test]
    fn test_fin_purges_out_of_order_data_past_fin() {
        let mut s = socket_established();
        let seq = REMOTE_SEQ + 1;
        send!(s, SEND_TEMPL.seq(seq + 3).ack(LOCAL_SEQ + 1).data(b"defXYZ"), Some(RECV_TEMPL
            .seq(LOCAL_SEQ + 1).ack(seq)));
        send!(s, SEND_TEMPL.fin().seq(seq).ack(LOCAL_SEQ + 1).data(b"abc"));
        assert_eq!(s.recv_queue(), 3);
        assert_eq!(s.rx_buffer.store.out_of_order_span(), 0);
        assert_eq!(s.state, State::CloseWait);
        recv!(s, [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(seq + 4).win(64)]);
        let data = drain_bytes(&mut s);
        assert_eq!(data.len(), 3);
        assert_eq!(&data[..3], b"abc");
        assert_eq!(s.recv().unwrap_err(), RecvError::Finished);
    }

    #[test]
    fn test_established_close() {
        let mut s = socket_established();
        s.close();
        assert_eq!(s.state, State::FinWait1);
        sanity!(s, socket_fin_wait_1());
    }

    #[test]
    fn test_established_abort() {
        let mut s = socket_established();
        s.abort();
        assert_eq!(s.state, State::Closed);
        recv!(
            s,
            [RECV_TEMPL.rst().seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1)]
        );
    }

    #[test]
    fn test_fin_wait_1_recv() {
        let mut s = socket_fin_wait_1();
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(&b"abc"[..])
        );
        assert_eq!(s.state, State::FinWait1);
        {
            let frame = s.recv().unwrap().unwrap();
            let data = frame.payload();
            assert_eq!(data, b"abc");
        }
    }

    // =========================================================================================//
    // Tests for the FIN-WAIT-2 state.
    // =========================================================================================//

    #[test]
    fn test_fin_wait_2_recv() {
        let mut s = socket_fin_wait_2();
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1 + 1).data(&b"abc"[..])
        );
        assert_eq!(s.state, State::FinWait2);
        {
            let frame = s.recv().unwrap().unwrap();
            let data = frame.payload();
            assert_eq!(data, b"abc");
        }
        recv!(
            s,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1 + 1).ack(REMOTE_SEQ + 1 + 3)]
        );
    }

    // =========================================================================================//
    // Tests for the TIME-WAIT state.
    // =========================================================================================//

    #[test]
    fn test_time_wait_from_fin_wait_2_ack() {
        let mut s = socket_time_wait(false);
        recv!(
            s,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1 + 1).ack(REMOTE_SEQ + 1 + 1)]
        );
    }

    #[test]
    fn test_time_wait_timeout() {
        let mut s = socket_time_wait(false);
        recv!(
            s,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1 + 1).ack(REMOTE_SEQ + 1 + 1)]
        );
        assert_eq!(s.state, State::TimeWait);
        recv_nothing!(s, time 60_000);
        assert_eq!(s.state, State::Closed);
    }

    fn peer_rst(s: &mut TestSocket) {
        assert_eq!(send(s, Instant::from_millis(0), &SEND_TEMPL.rst().seq(REMOTE_SEQ + 1)
            .ack(LOCAL_SEQ + 1)), None);
    }

    #[test]
    fn reset_by_peer_after_established_rst() {
        let mut s = socket_established();
        assert!(!s.reset_by_peer());
        peer_rst(&mut s);
        assert_eq!(s.state, State::Closed);
        assert!(s.reset_by_peer());
    }

    // =========================================================================================//
    // Tests for the CLOSE-WAIT state.
    // =========================================================================================//

    #[test]
    fn test_close_wait_ack() {
        let mut s = socket_close_wait();
        s.send_slice(b"abcdef").unwrap();
        recv!(
            s,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1 + 1).data(&b"abcdef"[..])]
        );
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1 + 1).ack(LOCAL_SEQ + 1 + 6)
        );
    }

    #[test]
    fn test_last_ack_close() {
        let mut s = socket_last_ack();
        s.close();
        assert_eq!(s.state, State::LastAck);
    }

    #[test]
    fn test_three_way_handshake() {
        let mut s = socket_listen();
        send!(
            s,
            SEND_TEMPL.syn().seq(REMOTE_SEQ).no_ack()
        );
        assert_eq!(s.state(), State::SynReceived);
        assert_eq!(s.tuple, Some(TUPLE));
        recv!(
            s,
            [RECV_TEMPL.syn().seq(LOCAL_SEQ).ack(REMOTE_SEQ + 1).mss(BASE_MSS)]
        );
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1)
        );
        assert_eq!(s.state(), State::Established);
        assert_eq!(s.local_seq_no, LOCAL_SEQ + 1);
        assert_eq!(s.remote_seq_no, REMOTE_SEQ + 1);
    }

    #[test]
    fn test_remote_close() {
        let mut s = socket_established();
        send!(
            s,
            SEND_TEMPL.fin().seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1)
        );
        assert_eq!(s.state, State::CloseWait);
        recv!(
            s,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1 + 1)]
        );
        s.close();
        assert_eq!(s.state, State::LastAck);
        recv!(
            s,
            [RECV_TEMPL.fin().seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1 + 1)]
        );
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1 + 1).ack(LOCAL_SEQ + 1 + 1)
        );
        assert_eq!(s.state, State::Closed);
    }

    #[test]
    fn test_local_close() {
        let mut s = socket_established();
        s.close();
        assert_eq!(s.state, State::FinWait1);
        recv!(
            s,
            [RECV_TEMPL.fin().seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1)]
        );
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1 + 1)
        );
        assert_eq!(s.state, State::FinWait2);
        send!(
            s,
            SEND_TEMPL.fin().seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1 + 1)
        );
        assert_eq!(s.state, State::TimeWait);
        recv!(
            s,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1 + 1).ack(REMOTE_SEQ + 1 + 1)]
        );
    }

    #[test]
    fn test_congestion_window_limits_data_in_flight() {
        let mut s = socket_established_with_buffer_sizes(8192, 64);
        s.remote_win_len = 65535;
        s.remote_mss = 1024;

        let data = [b'x'; 8192];
        s.send_slice(&data[..]).unwrap();

        // This fixture uses the pre-handshake Cubic window of 2048 bytes: only two
        // 1024-byte segments may be in flight, the rest must wait for ACKs.
        recv!(s, time 0, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1).data(&data[..1024])));
        recv!(s, time 0, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1 + 1024).ack(REMOTE_SEQ + 1)
            .data(&data[..1024])));
        recv_nothing!(s, time 0);

        // ACKing one segment frees congestion window space and grows
        // cwnd (slow start), allowing further segments out.
        send!(s, time 10, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1 + 1024).win(65535));
        recv!(s, time 10, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1 + 2048).ack(REMOTE_SEQ + 1)
            .data(&data[..1024])));
    }

    #[test]
    fn test_congestion_window_doesnt_limit_fast_retransmit() {
        let mut s = socket_established_with_buffer_sizes(8192, 64);
        s.remote_win_len = 65535;
        s.remote_mss = 1024;

        // Normal ACK of previously received segment
        send!(s, time 0, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(65535));

        let data = [b'x'; 8192];
        s.send_slice(&data[..]).unwrap();

        // The pre-handshake Cubic window is 2048 bytes, allowing 2 segments
        recv!(s, time 0, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1).data(&data[..1024])));

        recv!(s, time 0, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1 + 1024).ack(REMOTE_SEQ + 1)
            .data(&data[..1024])));
        recv_nothing!(s, time 0);

        // Send three duplicate ACKS, treating the first segment as lost
        send!(s, time 10, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(65535));
        send!(s, time 10, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(65535));
        send!(s, time 10, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(65535));

        // A fast retrnasmit should be sent and not be blocked by congestion control
        recv!(s, time 20, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1)
            .data(&data[..1024])));
    }

    #[test]
    fn test_data_retransmit_bursts() {
        let mut s = socket_established();
        s.remote_mss = 6;
        s.send_slice(b"abcdef012345").unwrap();

        recv!(s, time 0, Ok(RECV_TEMPL.ctl(TcpControl::None).seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1)
            .data(&b"abcdef"[..])), exact);
        recv!(s, time 0, Ok(RECV_TEMPL.psh().seq(LOCAL_SEQ + 1 + 6).ack(REMOTE_SEQ + 1)
            .data(&b"012345"[..])), exact);
        recv_nothing!(s, time 0);

        recv_nothing!(s, time 50);

        recv!(s, time 300, Ok(RECV_TEMPL.ctl(TcpControl::None).seq(LOCAL_SEQ + 1)
            .ack(REMOTE_SEQ + 1).data(&b"abcdef"[..])), exact);
        recv!(s, time 450, Ok(RECV_TEMPL.psh().seq(LOCAL_SEQ + 1 + 6).ack(REMOTE_SEQ + 1)
            .data(&b"012345"[..])), exact);
        recv_nothing!(s, time 500);
    }

    #[test]
    fn test_data_retransmit_bursts_half_ack() {
        let mut s = socket_established();
        s.remote_mss = 6;
        s.send_slice(b"abcdef012345").unwrap();

        recv!(s, time 0, Ok(RECV_TEMPL.ctl(TcpControl::None).seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1)
            .data(&b"abcdef"[..])), exact);
        recv!(s, time 0, Ok(RECV_TEMPL.psh().seq(LOCAL_SEQ + 1 + 6).ack(REMOTE_SEQ + 1)
            .data(&b"012345"[..])), exact);
        // Acknowledge the first packet: a 5 ms sample, SRTT = 5 ms, 4·RTTVAR = 10 ms raised
        // to the 50 ms floor, RTO = 55 ms.
        send!(s, time 5, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1 + 6).win(6));
        recv_nothing!(s, time 59);
        // The second packet should be re-sent.
        recv!(s, time 60, Ok(RECV_TEMPL.psh().seq(LOCAL_SEQ + 1 + 6).ack(REMOTE_SEQ + 1)
            .data(&b"012345"[..])), exact);

        recv_nothing!(s, time 169);
    }

    #[test]
    fn test_fast_retransmit_after_triple_duplicate_ack() {
        let mut s = socket_established();
        s.remote_mss = 3;

        // Normal ACK of previously received segment
        send!(s, time 0, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1));

        // Send a long string of text divided into several packets
        // because of previously received "window_len"
        s.send_slice(b"aaaBBBcccDDDeeeFFF").unwrap();

        // This packet is lost
        recv!(s, time 1000, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1)
            .data(&b"aaa"[..])));

        // These packets arrive
        recv!(s, time 1005, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1 + 3).ack(REMOTE_SEQ + 1)
            .data(&b"BBB"[..])));
        recv!(s, time 1010, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1 + (3 * 2)).ack(REMOTE_SEQ + 1)
            .data(&b"ccc"[..])));
        recv!(s, time 1015, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1 + (3 * 3)).ack(REMOTE_SEQ + 1)
            .data(&b"DDD"[..])));

        // Duplicate ACKs trigger fast rentramsit after 3rd successive one
        send!(s, time 1050, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1));
        send!(s, time 1055, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1));
        send!(s, time 1060, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1));

        // Fast retransmit should have triggered
        recv!(s, time 1100, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1)
            .data(&b"aaa"[..])));

        // Transmission should continue as normal after re-transitting the first segment
        recv!(s, time 1105, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1 + (3 * 4)).ack(REMOTE_SEQ + 1)
            .data(&b"eee"[..])));
        recv!(s, time 1110, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1 + (3 * 5)).ack(REMOTE_SEQ + 1)
            .data(&b"FFF"[..])));

        // ACK all received segments
        send!(s, time 1120, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1 + (3 * 5)));
    }

    /// Established with a 3-byte MSS: "aaaBBBcccDDD" is in flight, "aaa" lost.
    /// Three duplicate ACKs start a fast retransmit, whose emit fails at time 20.
    fn socket_fast_retransmit_emit_failed() -> TestSocket {
        let mut s = socket_established();
        s.remote_mss = 3;
        s.send_slice(b"aaaBBBcccDDD").unwrap();
        for (offset, payload) in [(0, b"aaa"), (3, b"BBB"), (6, b"ccc"), (9, b"DDD")] {
            recv!(s, time 0, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1 + offset).ack(REMOTE_SEQ + 1)
                .data(&payload[..])));
        }
        // The first ACK of LOCAL_SEQ + 1 is fresh, the next three are duplicates.
        for _ in 0..4 {
            send!(s, time 10, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1));
        }
        // The device takes no packet.
        s.cx.set_now(Instant::from_millis(20));
        let result: Result<(), ()> = s.socket.dispatch(
            &mut s.cx,
            |_, _, (_, _, frame)| (Err(()), frame.map(OwnedFrame::freeze)),
        );
        assert_eq!(result, Err(()));
        s
    }

    fn partial_ack(s: &mut TestSocket, ack: TcpSeqNumber) {
        let now = s.cx.now().max(Instant::from_millis(30));
        assert_eq!(send(s, now, &SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(ack)), None);
    }

    #[test]
    fn partial_ack_retransmits_next_hole_immediately() {
        let mut s = socket_fast_retransmit_emit_failed();
        recv!(s, time 20, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1).data(b"aaa")));
        partial_ack(&mut s, LOCAL_SEQ + 7);
        assert_eq!(s.send_queue(), 6);
        recv!(s, time 30, [RECV_TEMPL.seq(LOCAL_SEQ + 7).ack(REMOTE_SEQ + 1).data(b"ccc")]);
    }

    #[test]
    fn partial_ack_does_not_cut_cubic_again() {
        let mut s = socket_fast_retransmit_emit_failed();
        partial_ack(&mut s, LOCAL_SEQ + 7);
        let window = s.congestion_controller.window();
        for _ in 0..3 {
            partial_ack(&mut s, LOCAL_SEQ + 7);
        }
        assert_eq!(s.socket.dispatch(&mut s.cx, |_, _, (_, _, frame)| (Ok::<_, ()>(()), frame.map(OwnedFrame::freeze))), Ok(()));
        assert_eq!(s.congestion_controller.window(), window);
    }

    #[test]
    fn test_retransmit_exponential_backoff() {
        let mut s = socket_established();
        s.send_slice(b"abcdef").unwrap();
        recv!(s, time 0, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1)
            .data(&b"abcdef"[..])));

        let expected_retransmission_instant = s.retransmission_timeout().total_millis() as i64;
        recv_nothing!(s, time expected_retransmission_instant - 1);
        recv!(s, time expected_retransmission_instant, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1)
            .ack(REMOTE_SEQ + 1).data(&b"abcdef"[..])));

        assert_eq!(s.timer.poll_at(), PollAt::Time(Instant::from_millis(900)));

        // "current time" is expected_retransmission_instant, and we want to wait 2 * retransmission timeout
        let expected_retransmission_instant = 3 * expected_retransmission_instant;

        recv_nothing!(s, time expected_retransmission_instant - 1);
        recv!(s, time expected_retransmission_instant, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1)
            .ack(REMOTE_SEQ + 1).data(&b"abcdef"[..])));
        assert_eq!(s.timer.poll_at(), PollAt::Time(Instant::from_millis(2100)));
    }

    #[test]
    fn test_retransmit_fin() {
        let mut s = socket_established();
        s.close();
        recv!(s, time 0, Ok(RECV_TEMPL.fin().seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1)));

        recv_nothing!(s, time 299);
        recv!(s, time 300, Ok(RECV_TEMPL.fin().seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1)));
    }

    // =========================================================================================//
    // Tests for window management.
    // =========================================================================================//

    #[test]
    fn test_maximum_segment_size() {
        let mut s = socket_listen();
        s.tx_queue = TxQueue::new(32767, s.tx_queue.source().clone());
        send!(
            s,
            SEND_TEMPL.syn().seq(REMOTE_SEQ).no_ack().mss(1000)
        );
        recv!(
            s,
            [RECV_TEMPL.syn().seq(LOCAL_SEQ).ack(REMOTE_SEQ + 1).mss(BASE_MSS)]
        );
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(32767)
        );
        s.send_slice(&[0; 1200][..]).unwrap();
        recv!(
            s,
            Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1).data(&[0; 1000][..]))
        );
    }

    #[test]
    fn test_zero_window_echo_ack_after_read() {
        let rx_len = 16384;
        let mut s = socket_with_buffer_sizes(1024, rx_len);
        s.set_ack_delay(Some(ACK_DELAY_DEFAULT));
        s.socket.listen(LISTEN_END).unwrap();
        // A 100 ms handshake RTT gives RTO = 100 + 4·50 = 300 ms, after the delayed ACK.
        let syn = SEND_TEMPL.syn().seq(REMOTE_SEQ).no_ack().mss(BASE_MSS);
        assert_eq!(send(&mut s, Instant::from_millis(-100), &syn), None);
        recv(&mut s, Instant::from_millis(-100), |result| {
            assert_eq!(result, Ok(RECV_TEMPL.syn().seq(LOCAL_SEQ).ack(REMOTE_SEQ + 1)
                .win(rx_len as u16).mss(BASE_MSS)));
        });
        send!(s, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(0));

        let data_seq = s.remote_seq_no;
        send!(s, time 1200, SEND_TEMPL.seq(data_seq).ack(LOCAL_SEQ + 1).win(0)
            .data(&[0; 1024]));
        assert_eq!(s.ack_delay_timer(),
                   AckDelayTimer::Waiting(Instant::from_millis(1210)));
        assert!(!s.delayed_ack_expired(s.cx.now()));
        assert!(!s.socket.seq_to_transmit());
        assert!(!s.window_to_update());
        recv_nothing!(s, time 1200);

        let echo = drain_bytes(&mut s);
        assert_eq!(echo.len(), 1024);
        assert_eq!(s.send_slice(&echo), Ok(1024));
        assert!(s.timer.is_idle());
        assert_eq!(s.last_scaled_window(), Some(rx_len as u16 - 1024));
        assert_eq!(s.scaled_window(), rx_len as u16);
        assert!(!s.window_to_update());
        assert_eq!(s.ack_delay_timer(),
                   AckDelayTimer::Waiting(Instant::from_millis(1210)));
        assert_eq!(s.socket.poll_at(), PollAt::Now);

        let ack = RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(data_seq + 1024).win(rx_len as u16);
        recv_nothing!(s, time 1200);
        assert_eq!(s.socket.poll_at(), PollAt::Time(Instant::from_millis(1210)));
        recv_nothing!(s, time 1209);
        recv!(s, time 1210, Ok(ack));
        assert_eq!(s.timer, Timer::ZeroWindowProbe {
            expires_at: Instant::from_millis(1500),
            backoff_applied: false,
        });
        assert_eq!(s.socket.poll_at(), PollAt::Time(Instant::from_millis(1500)));
        recv_nothing!(s, time 1210);
        assert_eq!(s.remote_last_seq, LOCAL_SEQ + 1);
        assert_eq!(s.send_queue(), 1024);

        let ack_number = s.remote_last_ack;
        let window_len = s.scaled_window();
        recv!(s, time 1500, [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack_opt(ack_number).win(window_len)
            .data(&[0])]);
        assert_eq!(s.timer.poll_at(), PollAt::Time(Instant::from_millis(2100)));
    }

    #[test]
    fn test_zero_window_probe_after_retransmit_timeout() {
        let mut s = socket_established();
        s.send_slice(b"abc").unwrap();
        recv!(s, time 100_000, [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1)
            .data(&b"abc"[..])]);
        send!(s, time 100_100, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(0));
        assert!(s.timer.is_retransmit());
        recv_nothing!(s, time 100_299);
        recv!(s, time 100_300, [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1).data(&b"a"[..])]);
        assert_eq!(s.timer, Timer::ZeroWindowProbe {
            expires_at: Instant::from_millis(100_900),
            backoff_applied: false,
        });
        assert_eq!(s.socket.poll_at(), PollAt::Time(Instant::from_millis(100_900)));
        recv_nothing!(s, time 100_899);
        recv!(s, time 100_900, [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1).data(&b"a"[..])]);
        assert_eq!(s.timer, Timer::ZeroWindowProbe {
            expires_at: Instant::from_millis(102_100),
            backoff_applied: false,
        });
        recv_nothing!(s, time 102_099);
        recv!(s, time 102_100, [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1).data(&b"a"[..])]);
    }

    #[test]
    fn test_zero_window_probe_exit() {
        let mut s = socket_established();

        s.send_slice(b"abcdef123456!@#$%^").unwrap();

        assert!(!s.timer.is_zero_window_probe());

        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(0)
        );

        assert!(s.timer.is_zero_window_probe());

        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(6)
        );

        assert!(!s.timer.is_zero_window_probe());
    }

    #[test]
    fn test_zero_window_probe_not_capped_by_cwnd() {
        let mut s = socket_established_with_buffer_sizes(8192, 64);
        s.remote_win_len = 65535;
        s.remote_mss = 1024;

        let data = [b'x'; 4096];
        s.send_slice(&data[..]).unwrap();

        // The pre-handshake Cubic window is 2048: two segments fill the congestion window
        // exactly, leaving cwnd_remaining() == 0.
        recv!(s, time 0, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1).data(&data[..1024])));
        recv!(s, time 0, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1 + 1024).ack(REMOTE_SEQ + 1)
            .data(&data[..1024])));
        recv_nothing!(s, time 0);

        // The remote closes its window without acknowledging anything new, so
        // no congestion window space is freed either.
        send!(s, time 10, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(0));

        // Arm the probe timer. (Set directly because the ACK above carries no
        // new data; in real traffic this state is reached e.g. when the
        // controller shrinks cwnd below the flight size while probing.)
        s.timer
            .set_for_zero_window_probe(Instant::from_millis(10), Duration::from_millis(100));

        // The probe must carry 1 byte of data past the window edge even though
        // the congestion window is exhausted: an empty probe occupies no
        // sequence space and elicits no reply, so the connection would stall
        // if the remote's window update got lost.
        recv!(s, time 110, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1 + 2048).ack(REMOTE_SEQ + 1)
            .data(&data[..1])));
        // No RTT sample yet, so the backed-off probe interval is 2 · 300 ms.
        assert_eq!(s.timer.poll_at(), PollAt::Time(Instant::from_millis(710)));
    }

    #[test]
    fn test_zero_window_probe_shift() {
        let mut s = socket_established();

        s.send_slice(b"abcdef123456!@#$%^").unwrap();
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(0)
        );

        recv_nothing!(s, time 299);
        recv!(
            s,
            time 300,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1).data(&b"a"[..])]
        );
        assert_eq!(s.timer.poll_at(), PollAt::Time(Instant::from_millis(900)));

        recv_nothing!(s, time 899);
        recv!(
            s,
            time 900,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1).data(&b"a"[..])]
        );
        assert_eq!(s.timer.poll_at(), PollAt::Time(Instant::from_millis(2100)));

        // ack the ZWP byte, but still advertise zero window.
        // this should restart the ZWP timer.
        send!(
            s,
            time 1000,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 2).win(0)
        );

        // ZWP should be sent at 1000+300 = 1300
        recv_nothing!(s, time 1299);
        recv!(
            s,
            time 1300,
            [RECV_TEMPL.seq(LOCAL_SEQ + 2).ack(REMOTE_SEQ + 1).data(&b"b"[..])]
        );
    }

    // =========================================================================================//
    // Tests for reassembly.
    // =========================================================================================//

    #[test]
    fn test_out_of_order() {
        let mut s = socket_established();
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1 + 3).ack(LOCAL_SEQ + 1).data(&b"def"[..]),
            Some(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1))
        );
        assert!(s.recv().unwrap().is_none());
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(&b"abcdef"[..]),
            Some(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1 + 6).win(64))
        );
        {
            let frame = s.recv().unwrap().unwrap();
            let buffer = frame.payload();
            assert_eq!(buffer, b"abcdef");
        }
    }

    #[test]
    fn test_buffer_wraparound_rx() {
        let mut s = socket_established();
        s.rx_buffer = RxBuffer::new(6);
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(&b"abc"[..])
        );
        {
            let frame = s.recv().unwrap().unwrap();
            let buffer = frame.payload();
            assert_eq!(buffer, b"abc");
        }
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1 + 3).ack(LOCAL_SEQ + 1).data(&b"defghi"[..])
        );
        let data = drain_bytes(&mut s);
        assert_eq!(data.len(), 6);
        assert_eq!(data, &b"defghi"[..]);
    }

    // =========================================================================================//
    // Tests for graceful vs ungraceful rx close
    // =========================================================================================//

    #[test]
    fn test_rx_close_fin_in_fin_wait_1() {
        let mut s = socket_fin_wait_1();
        send!(
            s,
            SEND_TEMPL.fin().seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(&b"abc"[..])
        );
        assert_eq!(s.state, State::Closing);
        {
            let frame = s.recv().unwrap().unwrap();
            let data = frame.payload();
            assert_eq!(data, b"abc");
        }
        assert_eq!(s.recv().unwrap_err(), RecvError::Finished);
    }

    #[test]
    fn test_rx_close_rst_with_hole() {
        let mut s = socket_established();
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(&b"abc"[..])
        );
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1 + 6).ack(LOCAL_SEQ + 1).data(&b"ghi"[..]),
            Some(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1 + 3).win(64))
        );
        send!(
            s,
            SEND_TEMPL.rst().seq(REMOTE_SEQ + 1 + 3).ack(LOCAL_SEQ + 1)
        );
        {
            let frame = s.recv().unwrap().unwrap();
            let data = frame.payload();
            assert_eq!(data, b"abc");
        }
        assert_eq!(s.recv().unwrap_err(), RecvError::InvalidState);
    }

    // =========================================================================================//
    // Tests for delayed ACK
    // =========================================================================================//

    #[test]
    fn test_delayed_ack() {
        let mut s = socket_established();
        s.set_ack_delay(Some(ACK_DELAY_DEFAULT));
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(&b"abc"[..])
        );

        // No ACK is immediately sent.
        recv_nothing!(s);

        // After 10ms, it is sent.
        recv!(s, time 11, Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1 + 3).win(64)));
    }

    #[test]
    fn test_delayed_ack_every_rmss() {
        let mut s = socket_established_with_buffer_sizes(DEFAULT_MSS * 2, DEFAULT_MSS * 2);
        s.set_ack_delay(Some(ACK_DELAY_DEFAULT));
        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(&[0; DEFAULT_MSS - 1])
        );

        // No ACK is immediately sent.
        recv_nothing!(s);

        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1 + (DEFAULT_MSS - 1)).ack(LOCAL_SEQ + 1).data(&b"a"[..])
        );

        // The receive window doubles relative to the unacknowledged right edge.
        recv!(s, [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1 + DEFAULT_MSS)
            .win((DEFAULT_MSS * 2) as u16)]);

        send!(
            s,
            SEND_TEMPL.seq(REMOTE_SEQ + 1 + DEFAULT_MSS).ack(LOCAL_SEQ + 1).data(&b"a"[..])
        );

        // The last byte is acknowledged when the delayed ACK timer expires.
        recv!(
            s,
            time 10,
            Ok(RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1 + (DEFAULT_MSS + 1))
                .win((DEFAULT_MSS * 2) as u16))
        );
    }

    // =========================================================================================//
    // Tests for prompt sending (no Nagle hold; subject only to window/cwnd)
    // =========================================================================================//

    #[test]
    fn test_full_segment_sent_promptly() {
        const EFFECTIVE_MSS: usize = 64;

        let mut s = socket_established_with_buffer_sizes(256, 64);
        s.remote_mss = u16::try_from(EFFECTIVE_MSS).expect("test MSS exceeds u16");

        s.send_slice(b"abcdef").unwrap();
        recv!(
            s,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1).ack(REMOTE_SEQ + 1).data(&b"abcdef"[..])]
        );

        s.send_slice(&[0; EFFECTIVE_MSS]).unwrap();
        recv!(
            s,
            time 0,
            [RECV_TEMPL.seq(LOCAL_SEQ + 1 + 6).ack(REMOTE_SEQ + 1).data(&[0; EFFECTIVE_MSS])]
        );
    }

    // =========================================================================================//
    // Tests for packet filtering.
    // =========================================================================================//

    #[test]
    fn test_doesnt_accept_wrong_port() {
        let mut s = socket_established();
        s.rx_buffer = RxBuffer::new(6);

        let tcp_repr = SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).dst_port(LOCAL_PORT + 1);
        assert!(!s.socket.accepts(&mut s.cx, &SEND_IP_TEMPL, &tcp_repr));

        let tcp_repr = SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).src_port(REMOTE_PORT + 1);
        assert!(!s.socket.accepts(&mut s.cx, &SEND_IP_TEMPL, &tcp_repr));
    }

    #[test]
    fn test_doesnt_accept_wrong_ip() {
        let mut s = socket_established();

        let tcp_repr = SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).data(&b"abcdef"[..]);

        let ip_repr = IpReprIpvX(IpvXRepr {
            src_addr: REMOTE_ADDR,
            dst_addr: LOCAL_ADDR,
            next_header: IpProtocol::Tcp,
            payload_len: tcp_repr.buffer_len(),
            hop_limit: 64,
        });
        assert!(s.socket.accepts(&mut s.cx, &ip_repr, &tcp_repr));

        let ip_repr_wrong_src = IpReprIpvX(IpvXRepr {
            src_addr: OTHER_ADDR,
            dst_addr: LOCAL_ADDR,
            next_header: IpProtocol::Tcp,
            payload_len: tcp_repr.buffer_len(),
            hop_limit: 64,
        });
        assert!(!s.socket.accepts(&mut s.cx, &ip_repr_wrong_src, &tcp_repr));

        let ip_repr_wrong_dst = IpReprIpvX(IpvXRepr {
            src_addr: REMOTE_ADDR,
            dst_addr: OTHER_ADDR,
            next_header: IpProtocol::Tcp,
            payload_len: tcp_repr.buffer_len(),
            hop_limit: 64,
        });
        assert!(!s.socket.accepts(&mut s.cx, &ip_repr_wrong_dst, &tcp_repr));
    }

    // =========================================================================================//
    // Timer tests
    // =========================================================================================//

    #[test]
    fn test_timer_retransmit() {
        const RTO: Duration = Duration::from_millis(100);
        let mut r = Timer::new();
        assert!(!r.should_retransmit(Instant::from_secs(1)));
        r.set_for_retransmit(Instant::from_millis(1000), RTO);
        assert!(!r.should_retransmit(Instant::from_millis(1000)));
        assert!(!r.should_retransmit(Instant::from_millis(1050)));
        assert!(r.should_retransmit(Instant::from_millis(1101)));
        r.set_for_retransmit(Instant::from_millis(1101), RTO);
        assert!(!r.should_retransmit(Instant::from_millis(1101)));
        assert!(!r.should_retransmit(Instant::from_millis(1150)));
        assert!(!r.should_retransmit(Instant::from_millis(1200)));
        assert!(r.should_retransmit(Instant::from_millis(1301)));
        r.set_for_idle();
        assert!(!r.should_retransmit(Instant::from_millis(1350)));
    }

    #[test]
    fn smoothed_rtt_follows_rfc6298() {
        let min = MIN_RTO.total_micros();
        let init = DEFAULT_RTO.total_micros();
        let mut r = SmoothedRtt::default();
        assert!(!r.have_measurement);
        assert_eq!(r.retransmission_timeout(min, init), DEFAULT_RTO);
        // Microseconds; divisions round up. 4·RTTVAR stays above the 50 ms floor throughout.
        // 101 ms first: SRTT = 101000, RTTVAR = 50500, RTO = 101000 + 4·50500 = 303000.
        // 102 ms: RTTVAR = (3·50500 + 1000)/4 = 38125, SRTT = (7·101000 + 102000)/8 = 101125,
        //   RTO = 101125 + 152500 = 253625.
        // 109 ms: RTTVAR = (3·38125 + 7875)/4 = 30562.5 -> 30563,
        //   SRTT = (7·101125 + 109000)/8 = 102109.375 -> 102110, RTO = 102110 + 122252 = 224362.
        // 9 ms: RTTVAR = (3·30563 + 93110)/4 = 46199.75 -> 46200,
        //   SRTT = (7·102110 + 9000)/8 = 90471.25 -> 90472, RTO = 90472 + 184800 = 275272.
        for (index, (sample, srtt, rttvar, rto)) in [
            (101, 101_000, 50_500, 303_000),
            (102, 101_125, 38_125, 253_625),
            (109, 102_110, 30_563, 224_362),
            (9, 90_472, 46_200, 275_272),
        ]
        .into_iter()
        .enumerate()
        {
            let sent_at = Instant::from_millis(index as i64 * 1000);
            let seq = LOCAL_SEQ + index + 1;
            r.on_send(sent_at, seq);
            r.on_ack(sent_at + Duration::from_millis(sample), seq);
            assert!(r.have_measurement);
            assert_eq!((r.srtt, r.rttvar), (srtt, rttvar));
            assert_eq!(r.retransmission_timeout(min, init), Duration::from_micros(rto));
            assert_eq!(r.timestamp(), None);
        }
        // 30 µs: 4·RTTVAR = 60 µs is raised to the 50 ms floor, so SRTT + 50 ms = 50.03 ms.
        let mut r = SmoothedRtt::default();
        r.sample(30);
        assert_eq!(r.retransmission_timeout(min, init), Duration::from_micros(50_030));
        // 30 s: 30 + 4·15 = 90 s, capped at 60 s.
        let mut r = SmoothedRtt::default();
        r.sample(30_000_000);
        assert_eq!(r.retransmission_timeout(min, init), Duration::from_secs(60));
    }

    #[test]
    fn retransmitted_segment_does_not_sample_rtt() {
        for state in [State::SynSent, State::SynReceived, State::Established, State::FinWait1] {
            let mut s = match state {
                State::SynSent => socket_syn_sent(),
                State::SynReceived => socket_syn_received(),
                _ => socket_established(),
            };
            if state == State::Established {
                s.send_slice(b"abcdef").unwrap();
            } else if state == State::FinWait1 {
                s.close();
            }
            let mut ack = LOCAL_SEQ;
            recv(&mut s, Instant::ZERO, |result| {
                let repr = result.unwrap();
                ack = repr.seq_number + repr.segment_len();
            });
            assert!(s.rtte.timestamp().is_some());
            recv(&mut s, Instant::from_millis(1000), |result| {
                let repr = result.unwrap();
                assert_eq!(repr.seq_number + repr.segment_len(), ack);
            });
            assert_eq!(s.rtte.timestamp(), None);
            send!(s, time 1100, SEND_TEMPL
                .ctl(if state == State::SynSent { TcpControl::Syn } else { TcpControl::None })
                .seq(if state == State::SynSent { REMOTE_SEQ } else { REMOTE_SEQ + 1 }).ack(ack));
            assert!(!s.rtte.have_measurement, "{state}");
        }
    }

    #[test]
    fn rto_backoff_resets_on_snd_una_progress() {
        for state in [State::SynSent, State::SynReceived, State::Established, State::FinWait1] {
            let mut s = match state {
                State::SynSent => socket_syn_sent(),
                State::SynReceived => socket_syn_received(),
                _ => socket_established(),
            };
            // No RTT sample is taken (every ACK covers retransmitted data): base RTO 300 ms.
            if state == State::Established {
                s.send_slice(b"abcdef").unwrap();
            } else if state == State::FinWait1 {
                s.close();
            }
            let mut ack = LOCAL_SEQ;
            for time in [0, 1000, 3000] {
                recv(&mut s, Instant::from_millis(time), |result| {
                    let repr = result.unwrap();
                    ack = repr.seq_number + repr.segment_len();
                });
            }
            assert_eq!(s.timer, Timer::Retransmit {
                expires_at: Instant::from_millis(4200),
            });
            if state == State::Established {
                for stale_ack in [LOCAL_SEQ, LOCAL_SEQ + 1] {
                    send!(s, time 3100, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(stale_ack).win(256));
                    assert_eq!(s.retransmission_timeout(), Duration::from_millis(1200));
                    assert_eq!(s.timer, Timer::Retransmit {
                        expires_at: Instant::from_millis(4200),
                    });
                }
                send!(s, time 3150, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 4));
                assert_eq!(s.local_seq_no, LOCAL_SEQ + 4);
                assert_eq!(s.rto_backoff, 0);
                assert_eq!(s.timer, Timer::Retransmit {
                    expires_at: Instant::from_millis(3450),
                });
            }
            send!(s, time 3200, SEND_TEMPL
                .ctl(if state == State::SynSent { TcpControl::Syn } else { TcpControl::None })
                .seq(if state == State::SynSent { REMOTE_SEQ } else { REMOTE_SEQ + 1 }).ack(ack));
            assert_eq!(s.local_seq_no, ack);
            assert_eq!(s.retransmission_timeout(), Duration::from_millis(300), "{state}");
        }
    }

    #[test]
    fn measured_rto_clears_on_reset_and_reconnect() {
        // RTT 200 ms: RTO = 600 ms.
        let mut s = socket_established_with_rtt(Duration::from_millis(200));
        s.send_slice(b"abcdef").unwrap();
        recv(&mut s, Instant::ZERO, |result| {
            assert_eq!(result.unwrap().payload, b"abcdef");
        });
        assert_eq!(s.timer, Timer::Retransmit {
            expires_at: Instant::from_millis(600),
        });
        recv(&mut s, Instant::from_millis(600), |result| {
            assert_eq!(result.unwrap().payload, b"abcdef");
        });
        assert_eq!(s.rto_backoff, 1);
        assert_eq!(s.timer, Timer::Retransmit {
            expires_at: Instant::from_millis(1800),
        });
        send!(s, time 700, SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 7));
        s.close();
        recv(&mut s, Instant::from_millis(800), |result| {
            assert_eq!(result.unwrap().control, TcpControl::Fin);
        });
        assert_eq!(s.timer, Timer::Retransmit {
            expires_at: Instant::from_millis(1400),
        });
        s.reset();
        assert_eq!(s.rto_backoff, 0);
        assert!(!s.rtte.have_measurement);
        s.listen(LOCAL_PORT).unwrap();
        send!(s, time 2000, SEND_TEMPL.syn().seq(REMOTE_SEQ).no_ack());
        recv(&mut s, Instant::from_millis(2000), |result| {
            assert_eq!(result.unwrap().control, TcpControl::Syn);
        });
        assert_eq!(s.timer, Timer::Retransmit {
            expires_at: Instant::from_millis(2300),
        });
        s.abort();
        s.socket.connect(&mut s.cx, REMOTE_END, LOCAL_END.port).unwrap();
        recv(&mut s, Instant::from_millis(3000), |result| {
            assert_eq!(result.unwrap().control, TcpControl::Syn);
        });
        assert_eq!(s.timer, Timer::Retransmit {
            expires_at: Instant::from_millis(3300),
        });
    }

    #[test]
    fn socket_always_uses_cubic() {
        for (configured, initial, threshold) in [(None, 1_048_576, 734_003), (Some(12000), 12000, 8400)] {
            let mut s = socket_with_buffer_sizes(2_097_152, 8192);
            if let Some(bytes) = configured {
                s.set_initial_window(bytes);
            }
            for _ in 0..2 {
                s.socket.listen(LISTEN_END).unwrap();
                assert_eq!(s.congestion_controller.window(), 2048);
                send!(s, SEND_TEMPL.syn().seq(REMOTE_SEQ).no_ack().win(32768).wscale(6)
                    .mss(BASE_MSS));
                recv(&mut s, Instant::ZERO, |result| {
                    assert_eq!(result.unwrap().control, TcpControl::Syn);
                });
                let ack = SEND_TEMPL.seq(REMOTE_SEQ + 1).ack(LOCAL_SEQ + 1).win(32768);
                send!(s, ack);
                assert_eq!(s.state(), State::Established);
                assert_eq!(s.congestion_controller.window(), initial);
                assert_eq!(s.send_slice(&vec![0; 2_097_152]), Ok(2_097_152));
                assert_eq!(flight(&mut s, 0), initial);
                for _ in 0..3 {
                    send!(s, ack);
                }
                recv(&mut s, Instant::ZERO, |result| {
                    let repr = result.unwrap();
                    assert_eq!(repr.seq_number, LOCAL_SEQ + 1);
                    assert_eq!(repr.payload.len(), BASE_MSS as usize);
                });
                assert_eq!(
                    s.congestion_controller.window(),
                    threshold + 3 * BASE_MSS as usize
                );
                send!(s, ack.ack(LOCAL_SEQ + 1 + initial));
                assert_eq!(s.congestion_controller.window(), threshold);
                send!(s, SEND_TEMPL.rst().seq(REMOTE_SEQ + 1).no_ack());
                assert_eq!(s.state(), State::Closed);
            }
        }
    }

    #[test]
    fn set_min_rto_and_initial_rto_sub_ms_survive_reset() {
        let mut s = socket();
        assert_eq!(s.min_rto(), MIN_RTO);
        assert_eq!(s.initial_rto(), DEFAULT_RTO);

        let min_rto = Duration::from_micros(200);
        let init_rto = Duration::from_micros(500);
        s.set_min_rto(min_rto);
        s.set_initial_rto(init_rto);
        assert_eq!(s.min_rto(), min_rto);
        assert_eq!(s.initial_rto(), init_rto);

        // Initial SYN uses configured initial_rto (500 us).
        s.socket.connect(&mut s.cx, REMOTE_END, LOCAL_END.port).unwrap();
        recv(&mut s, Instant::from_micros(1000), |result| {
            assert_eq!(result.unwrap().control, TcpControl::Syn);
        });
        assert_eq!(
            s.timer,
            Timer::Retransmit {
                expires_at: Instant::from_micros(1500),
            }
        );

        // Complete handshake in 30 us -> measured RTO uses srtt(30) + max(4*rttvar(60), min_rto(200)) = 230 us.
        assert_eq!(
            send(
                &mut s,
                Instant::from_micros(1030),
                &SEND_TEMPL.syn().seq(REMOTE_SEQ).ack(LOCAL_SEQ + 1),
            ),
            None
        );
        recv(&mut s, Instant::from_micros(1030), |result| {
            assert_eq!(result.unwrap().control, TcpControl::None);
        });
        assert_eq!(s.send_slice(b"order"), Ok(5));
        recv(&mut s, Instant::from_micros(2000), |result| {
            assert_eq!(result.unwrap().payload, b"order");
        });
        assert_eq!(
            s.timer,
            Timer::Retransmit {
                expires_at: Instant::from_micros(2230),
            }
        );

        // Survives abort/reset and reconnect.
        s.abort();
        s.socket.connect(&mut s.cx, REMOTE_END, LOCAL_END.port).unwrap();
        recv(&mut s, Instant::from_micros(5000), |result| {
            assert_eq!(result.unwrap().control, TcpControl::Syn);
        });
        assert_eq!(
            s.timer,
            Timer::Retransmit {
                expires_at: Instant::from_micros(5500),
            }
        );
    }
}
