use crate::{io, keep};
use dope::{timer, wake};

/// a stream after its first turn; dropped by `over`, stored by `stay`
#[must_use]
pub struct Turned<'a, 'd, P: io::Protocol<'d>, X, const N: usize> {
    pub(super) place: keep::Vacant<'a, 'd, P, X, N>,
    pub(super) far: keep::Far,
}

impl<'a, 'd, P: io::Protocol<'d>, X, const N: usize> Turned<'a, 'd, P, X, N>
where
    P::Host: keep::Lent<keep::Slot<P::Work, X>>,
{
    pub fn work(&mut self) -> &mut P::Work {
        self.far.work(&mut self.place.slot.0.keep)
    }

    pub fn bell(&self, wake: wake::Wake<'d>) -> wake::Wake<'d> {
        let keep::Vacant { seat, streams, .. } = &self.place;
        wake.part(seat.part(streams.base))
    }

    /// ends the stream and returns its place
    pub fn over(mut self, host: &mut P::Host) -> keep::Vacant<'a, 'd, P, X, N> {
        self.far.over(&mut self.place.slot.0.keep, host);
        self.place
    }

    /// stores the stream
    pub fn stay(self, own: X) -> keep::Stream<'a, 'd, P, X> {
        use crate::keep::streams::slot::Guest;
        let message = self.far.into();
        let guest = Guest { message, own };
        let keep::Vacant {
            seat,
            slot,
            streams,
        } = self.place;
        streams.opens().put(seat, slot, guest)
    }

    /// stores the stream with the answer of its first turn
    pub fn goes<A: io::Pace, B>(
        self,
        own: X,
        (said, now): (io::Said<B>, timer::Tick),
    ) -> keep::Stream<'a, 'd, P, X> {
        let mut stream = self.stay(own);
        stream.live.marks.held |= 1 << stream.at;
        stream.live.keep::<A, B>(&said, now);
        stream
    }
}
