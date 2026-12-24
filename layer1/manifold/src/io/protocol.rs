use crate::{io, keep};
use std::ops;

/// the state machine of one connection; each turn answers what to wait for
pub trait Protocol<'d>: Sized {
    /// shared by all connections of a worker
    type Host;
    /// set by the door; outlives the protocol
    type Hold;
    /// state of one message, blank again when it is over
    type Work: keep::Keep<'d, Self::Host>;
    /// a body sent without a copy
    type Load: AsRef<[u8]> + Clone + 'd;
    /// why the protocol gives up a connection
    type Error;

    /// most input bytes in one turn
    const RX: usize;
    /// most bytes written in one turn, loads aside
    const TX: usize;
    /// whether it reads while its output is still being sent
    const DUPLEX: bool;
    /// whether it writes first
    const FIRST: bool;

    fn open(host: &mut Self::Host, hold: &mut Self::Hold, from: io::Origin<'_>) -> Self;
    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        turn: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, Self::Error>;

    /// timed out, between messages if there is no work; `Continue` grants one more turn
    fn late(&mut self, _: Option<&mut Self::Work>) -> ops::ControlFlow<()> {
        ops::ControlFlow::Break(())
    }

    /// the peer left mid-message; `Continue` finishes the work without it
    fn lost(
        &mut self,
        _: &mut Self::Hold,
        _: &mut Self::Work,
        _: &mut Self::Host,
    ) -> ops::ControlFlow<()> {
        ops::ControlFlow::Break(())
    }

    /// `DUPLEX` for this connection
    fn is_duplex(&self) -> bool {
        Self::DUPLEX
    }

    /// whether the message progressed since the last call; `took`: input was read
    fn has_moved(&mut self, took: bool) -> bool {
        took
    }

    fn end(self, _: &mut Self::Host, _: io::Cause<Self::Error>) {}
}
