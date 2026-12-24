use crate::io;
use dope::queue;
use o3::data::bytes;

pub(crate) enum Tx<L> {
    None,
    /// a copy, with the bytes left
    Bytes(queue::Flight<queue::Haul>, io::Step, usize),
    /// a copy, and the body to send after it
    Head(queue::Flight<queue::Haul>, io::Step, usize, bytes::Rest<L>),
    /// a body, with the bytes until its due restarts
    Load(queue::Flight<queue::Haul>, io::Step, u32),
}

impl<L> Tx<L> {
    pub(crate) const fn left(&self, size: usize) -> usize {
        match self {
            Self::Bytes(_, _, n) | Self::Head(_, _, n, ..) => size - *n,
            _ => size,
        }
    }

    pub(crate) const fn answer(&mut self) -> Option<&mut io::Step> {
        match self {
            Self::Bytes(_, step, _) | Self::Head(_, step, ..) | Self::Load(_, step, _) => {
                Some(step)
            }
            Self::None => None,
        }
    }

    pub(crate) const fn is_out(&self) -> bool {
        matches!(self, Self::Bytes(..) | Self::Head(..) | Self::Load(..))
    }
}
