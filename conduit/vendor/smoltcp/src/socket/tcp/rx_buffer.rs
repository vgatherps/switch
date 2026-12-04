use crate::phy::RxBuf;
use switch_frame::OwnedFrame;
use super::rx_store::RxStore;

/// An owned in-order TCP frame from one received segment.
#[derive(Debug)]
pub struct TcpFrame(pub(super) RxBuf);

impl TcpFrame {
    pub fn payload(&self) -> &[u8] {
        self.0.as_slice()
    }

    pub fn payload_mut(&mut self) -> &mut [u8] {
        self.0.as_mut_slice()
    }

    /// Raw NIC stamp of the segment that created this frame; 0 means none.
    pub fn rx_timestamp(&self) -> u64 {
        self.0.rx_timestamp()
    }

    /// Trim `cnt` bytes from the front of the payload in place.
    ///
    /// # Panics
    /// Panics if `cnt > self.payload().len()`.
    pub fn advance(&mut self, cnt: usize) {
        let len = self.0.as_slice().len();
        self.0.narrow(cnt..len);
    }

    /// Trim the payload to `len` bytes in place.
    ///
    /// # Panics
    /// Panics if `len > self.payload().len()`.
    pub fn truncate(&mut self, len: usize) {
        self.0.narrow(0..len);
    }

    /// Transfer the payload storage; it remains alive through its final clone.
    pub fn into_frame(self) -> OwnedFrame {
        self.0.into_frame(None)
    }
}

/// Receive storage for a TCP socket.
#[derive(Debug)]
pub struct RxBuffer {
    pub(super) store: RxStore,
    pub(super) capacity: usize,
}

impl RxBuffer {
    /// Set the receive window ceiling and its scale.
    pub fn new(capacity: usize) -> RxBuffer {
        RxBuffer {
            store: RxStore::new(),
            capacity,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tcp_frame_advance_and_truncate() {
        let mut frame = TcpFrame(RxBuf::from_vec(b"hello world".to_vec()));
        frame.advance(6);
        assert_eq!(frame.payload(), b"world");
        frame.truncate(3);
        assert_eq!(frame.payload(), b"wor");
        let owned = frame.into_frame();
        assert_eq!(&*owned, b"wor");
    }

    #[test]
    #[should_panic]
    fn tcp_frame_advance_out_of_bounds_panics() {
        let mut frame = TcpFrame(RxBuf::from_vec(b"abc".to_vec()));
        frame.advance(4);
    }

    #[test]
    #[should_panic]
    fn tcp_frame_truncate_out_of_bounds_panics() {
        let mut frame = TcpFrame(RxBuf::from_vec(b"abc".to_vec()));
        frame.truncate(4);
    }
}
