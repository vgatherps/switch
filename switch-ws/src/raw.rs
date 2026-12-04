//! ws:// lower layer: frames pass through untouched.

use core::convert::Infallible;
use core::marker::PhantomData;

use switch_frame::ImmutableFrame;
use switch_tls::{ChunkSlice, RxChunk, RxFrame};

use crate::lower::PlainRx;

enum FrameSlot<F> {
    Empty,
    Owned(F),
    Frozen { frame: ImmutableFrame, stamp: u64 },
}

/// Holds at most one frame. `T` is the send half it is paired with, which
/// receiving does not use.
pub struct Raw<F, T = ()> {
    frame: FrameSlot<F>,
    _tx: PhantomData<fn(&mut T)>,
}

impl<F, T> Raw<F, T> {
    pub fn new() -> Self {
        Raw { frame: FrameSlot::Empty, _tx: PhantomData }
    }
}

impl<F, T> Default for Raw<F, T> {
    fn default() -> Self {
        Raw::new()
    }
}

impl<F: RxFrame, T> PlainRx for Raw<F, T> {
    type Frame = F;
    type Tx = T;
    type Error = Infallible;

    fn push(&mut self, f: F) {
        assert!(self.current().is_empty(), "push with unconsumed bytes");
        self.frame = if f.payload().is_empty() { FrameSlot::Empty } else { FrameSlot::Owned(f) };
    }

    fn chunk(&mut self, _: &mut T) -> Result<Option<RxChunk<'_>>, Infallible> {
        match &self.frame {
            FrameSlot::Empty => return Ok(None),
            FrameSlot::Owned(f) if f.payload().is_empty() => {
                self.frame = FrameSlot::Empty;
                return Ok(None);
            }
            FrameSlot::Frozen { frame, .. } if frame.is_empty() => {
                self.frame = FrameSlot::Empty;
                return Ok(None);
            }
            FrameSlot::Owned(_) | FrameSlot::Frozen { .. } => {}
        }
        Ok(Some(match &mut self.frame {
            FrameSlot::Owned(f) => {
                let stamp = f.rx_timestamp();
                RxChunk { bytes: ChunkSlice::Mut(f.payload_mut()), rx_timestamp: stamp }
            }
            FrameSlot::Frozen { frame, stamp } => {
                RxChunk { bytes: ChunkSlice::Shared(frame), rx_timestamp: *stamp }
            }
            FrameSlot::Empty => unreachable!(),
        }))
    }

    fn take_frame(&mut self, len: usize, allow_freeze_tail: bool) -> Option<ImmutableFrame> {
        assert!(len <= self.current().len(), "take_frame past the current run");
        match &mut self.frame {
            FrameSlot::Frozen { frame, .. } => {
                if len == frame.len() {
                    let FrameSlot::Frozen { frame: out, .. } =
                        core::mem::replace(&mut self.frame, FrameSlot::Empty)
                    else {
                        unreachable!()
                    };
                    Some(out)
                } else {
                    Some(frame.split_to(len))
                }
            }
            FrameSlot::Owned(f) => {
                if !allow_freeze_tail && len < f.payload().len() {
                    return None;
                }
                let stamp = f.rx_timestamp();
                let FrameSlot::Owned(f) = core::mem::replace(&mut self.frame, FrameSlot::Empty)
                else {
                    unreachable!()
                };
                let owned = match f.into_frame() {
                    Ok(owned) => owned,
                    Err(f) => {
                        self.frame = FrameSlot::Owned(f);
                        return None;
                    }
                };
                let mut frozen = owned.freeze();
                let out = if len == frozen.len() {
                    frozen
                } else {
                    let out = frozen.split_to(len);
                    self.frame = FrameSlot::Frozen { frame: frozen, stamp };
                    out
                };
                Some(out)
            }
            FrameSlot::Empty => None,
        }
    }

    fn current(&self) -> &[u8] {
        match &self.frame {
            FrameSlot::Empty => &[],
            FrameSlot::Owned(f) => f.payload(),
            FrameSlot::Frozen { frame, .. } => frame,
        }
    }

    fn consume(&mut self, n: usize) {
        assert!(n <= self.current().len(), "consume past the current run");
        if n == 0 {
            return;
        }
        match &mut self.frame {
            FrameSlot::Owned(f) => {
                f.advance(n);
                if f.payload().is_empty() {
                    self.frame = FrameSlot::Empty;
                }
            }
            FrameSlot::Frozen { frame, .. } => {
                frame.advance(n);
                if frame.is_empty() {
                    self.frame = FrameSlot::Empty;
                }
            }
            FrameSlot::Empty => unreachable!(),
        }
    }

    fn discard(&mut self) {
        self.frame = FrameSlot::Empty;
    }

    fn eof(&self) -> bool {
        false
    }

    fn fin(&mut self, _: &mut T) -> Result<(), Infallible> {
        Ok(())
    }
}
