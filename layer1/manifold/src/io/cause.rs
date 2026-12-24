use dope_sys::kernel;

/// why a connection ended
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cause<E> {
    /// closed by the protocol
    Done,
    /// the peer closed
    Peer,
    /// a limit of `Pace` or a due has passed
    Late,
    /// a message or answer larger than its buffer
    Full,
    /// closed to make room, or because the worker stops
    Spare,
    Native(kernel::Error),
    /// the protocol around it failed
    Layer,
    Protocol(E),
}

impl<E> Cause<E> {
    pub fn as_ref(&self) -> Cause<&E> {
        match self {
            Self::Protocol(error) => Cause::Protocol(error),
            _ => self.below(),
        }
    }

    pub fn below<F>(&self) -> Cause<F> {
        match self {
            Self::Done => Cause::Done,
            Self::Peer => Cause::Peer,
            Self::Late => Cause::Late,
            Self::Full => Cause::Full,
            Self::Spare => Cause::Spare,
            Self::Native(code) => Cause::Native(*code),
            Self::Layer | Self::Protocol(_) => Cause::Layer,
        }
    }
}
