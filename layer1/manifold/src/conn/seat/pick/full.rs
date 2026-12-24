use crate::{
    conn::seat::pick,
    io::{self, tcp},
    worker,
};
use dope::queue;
use o3::data::bytes;

type Berth<'w, 'd, N, P> = queue::Berth<'w, 'd, pick::Fast<N, P>, <P as io::Protocol<'d>>::Load>;

/// the way out of a row that was at rest
type Way<'w, 'd, N, P> = tcp::Tcp<
    <P as io::Protocol<'d>>::Load,
    tcp::Fresh<'w, 'd, pick::Fast<N, P>, <P as io::Protocol<'d>>::Load>,
>;

/// an answer that is not yet sent
pub struct Full<'w, 'd, N, P: io::Protocol<'d>> {
    pub(crate) berth: Berth<'w, 'd, N, P>,
    pub(crate) load: Option<bytes::Rest<P::Load>>,
}

/// whether anything was sent; without a place the answer comes back unsent
type Went<'q, 'w, 'd, N, P, C> = Result<
    (bool, queue::Slots<'q, 'd, <C as queue::More>::Less>),
    (Full<'w, 'd, N, P>, queue::Slots<'q, 'd, C>),
>;

impl<'w, 'd, N: worker::Nat, P: io::Protocol<'d>> Full<'w, 'd, N, P> {
    /// splits a finished turn: its `Fin`, the input it took, its answer
    #[inline(always)]
    pub(crate) fn behind(visit: io::Io<'_, 'd, Way<'w, 'd, N, P>>) -> (tcp::Fin, usize, Self) {
        let tcp::Tcp { past, load } = visit.out;
        let tcp::Fresh { fin, berth } = past;
        (fin, visit.input.at() as usize, Self { berth, load })
    }

    pub(crate) fn size(&mut self) -> usize {
        let load = self.load.as_ref().map_or(0, |load| load.as_ref().len());
        self.berth.space().count() as usize + load
    }

    pub(crate) const fn is_none(&self) -> bool {
        self.berth.is_blank() && self.load.is_none()
    }

    #[inline(always)]
    pub(crate) fn send<'q, C: queue::More>(
        self,
        (row, slot): (u32, queue::Slot<'d>),
        slots: queue::Slots<'q, 'd, C>,
    ) -> Went<'q, 'w, 'd, N, P, C> {
        let Self { berth, load } = self;
        Ok(match load {
            None if berth.is_blank() => (false, slots.skip()),
            None => (true, berth.send(row, slots, slot)),
            Some(load) => match berth.hold() {
                Ok(hold) => (true, hold.send(row, load, slots, slot)),
                Err(berth) => {
                    let load = Some(load);
                    return Err((Self { berth, load }, slots));
                }
            },
        })
    }
}
