use crate::{
    conn::{self, life, seat},
    io,
};
use dope::queue;
use o3::proof::outcome;

/// the receive and send side of a row
pub trait Wires<'d, P: io::Protocol<'d>>: seat::Seats<'d, P> {
    fn open(_: &mut Self::Wire, _: &mut Self::Lane, _: u32) {}
    /// whether a receive is under way or queued for the end of the pass
    fn is_up(_: &Self::Wire) -> bool {
        false
    }
    /// cancels a receive that is not submitted yet
    fn stop(_: &mut Self::Wire) {}
    /// takes a lent page back; `Ok` if a receive was wanted meanwhile
    fn back<D: life::Door<'d, P>>(
        _: &mut Self::Wire,
        _: &Self::Lane,
        _: &P::Hold,
        _: &mut P::Host,
    ) -> Result<(), outcome::Dry> {
        Err(outcome::Dry)
    }
    fn lend<D: life::Door<'d, P>>(_: &mut Self::Wire, _: &P::Hold, _: &mut P::Host) {}
    /// receives if there is room beside the `kept` bytes
    fn arm<'q, const DRAIN: bool, K: conn::Kind<'d, Protocol = P>, C: queue::More>(
        wire: &mut Self::Wire,
        lane: &mut Self::Lane,
        at: (u32, queue::Slot<'d>),
        kept: usize,
        slots: queue::Slots<'q, 'd, C>,
    ) -> queue::Slots<'q, 'd, C::Less>;
    fn answer<'s>(wire: &'s mut Self::Wire, own: &'s mut Self::Own) -> Option<&'s mut io::Step>;
    fn can_hear<D: life::Door<'d, P>>(wire: &Self::Wire) -> bool;
    fn is_ended<D: life::Door<'d, P>>(wire: &Self::Wire) -> bool;
    /// whether output is being sent
    fn is_out(wire: &Self::Wire, own: &Self::Own) -> bool;
    fn is_away(wire: &Self::Wire, own: &Self::Own) -> bool;
    /// resets the wire; `Dry` while a desk still has its page
    fn close<D: life::Door<'d, P>>(_: &mut Self::Wire) -> Result<(), outcome::Dry> {
        Ok(())
    }
}
