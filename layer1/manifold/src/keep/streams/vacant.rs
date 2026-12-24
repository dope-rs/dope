use crate::{io, keep};

/// a place for a new stream
///
/// ```compile_fail,E0382
/// use dope_manifold::{io::Protocol, keep::{Lent, Slot, Vacant}};
///
/// fn over<'d, P: Protocol<'d>, X>(vacant: Vacant<'_, 'd, P, X, 1>, host: &mut P::Host)
/// where
///     P::Host: Lent<Slot<P::Work, X>>,
/// {
///     vacant.leave(host);
///     vacant.leave(host);
/// }
/// ```
#[must_use]
pub struct Vacant<'a, 'd, P: io::Protocol<'d>, X, const N: usize> {
    pub(super) seat: keep::Seat,
    pub(super) slot: keep::Slot<P::Work, X>,
    pub(super) streams: &'a mut keep::Streams<'d, P, X, N>,
}

/// the answer of the first turn, and the stream
type First<'a, 'd, P, X, B, const N: usize> = (io::Said<B>, keep::Turned<'a, 'd, P, X, N>);

impl<'a, 'd, P: io::Protocol<'d>, X, const N: usize> Vacant<'a, 'd, P, X, N>
where
    P::Host: keep::Lent<keep::Slot<P::Work, X>>,
{
    /// skips the first turn
    pub fn begin(self) -> keep::Turned<'a, 'd, P, X, N> {
        keep::Turned {
            place: self,
            far: keep::Far::default(),
        }
    }

    /// runs the first turn; an error frees the place
    pub fn turn<I: io::Io<'d, Peer = (), Load = P::Load>>(
        mut self,
        (inner, hold): (&mut P, &mut P::Hold),
        host: &mut P::Host,
        io: I,
    ) -> Result<First<'a, 'd, P, X, I::Brand, N>, P::Error> {
        use crate::keep::live::Link;
        let (start, bell) = (io.taken(), self.seat.part(self.streams.base));
        let (work, link) = (&mut self.slot.0.keep, &mut Link { io, bell });
        let (went, far) = keep::Far::begin(work, inner, (hold, host), link);
        let turned = keep::Turned { place: self, far };
        match went {
            Ok(went) => Ok((went.told(inner, link.io.taken() != start), turned)),
            Err(error) => {
                turned.over(host).leave(host);
                Err(error)
            }
        }
    }

    /// frees the place
    pub fn leave(self, host: &mut P::Host) {
        use crate::keep::Lent;
        self.streams.rise(self.seat, host);
        host.stock().free.push(self.slot);
    }
}
