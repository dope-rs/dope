use crate::{
    conn::seat::pick,
    io::{self, tcp},
    worker,
};
use dope::queue;

type Berth<'w, 'd, N, P> = queue::Berth<'w, 'd, pick::Fast<N, P>, <P as io::Protocol<'d>>::Load>;

/// the way out of a row that was at rest
type Way<'w, 'd, N, P> = tcp::Tcp<
    <P as io::Protocol<'d>>::Load,
    tcp::Fresh<'w, 'd, pick::Fast<N, P>, <P as io::Protocol<'d>>::Load>,
>;

/// an answer that is not yet sent
pub struct Full<'w, 'd, N, P: io::Protocol<'d>> {
    pub(crate) berth: Berth<'w, 'd, N, P>,
    pub(crate) more: Option<tcp::More<P::Load>>,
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
        let tcp::Tcp { past, more } = visit.out;
        let tcp::Fresh { fin, berth } = past;
        (fin, visit.input.at() as usize, Self { berth, more })
    }

    pub(crate) fn size(&mut self) -> usize {
        let load = match &self.more {
            Some(tcp::More::Load(load)) => load.as_ref().len(),
            _ => 0,
        };
        self.berth.space().count() as usize + load
    }

    pub(crate) const fn is_none(&self) -> bool {
        self.berth.is_blank() && !matches!(self.more, Some(tcp::More::Load(_)))
    }

    /// the end of a short turn: whether anything was sent; the kernel hears first how much it may hold
    #[inline(always)]
    pub(crate) fn go<'q>(
        self,
        (row, slot): (u32, queue::Slot<'d>),
        slots: queue::Slots<'q, 'd, queue::Two>,
        pass: &io::Pass<'d>,
    ) -> Result<bool, (Self, queue::Slots<'q, 'd, queue::Two>)> {
        let Self { mut berth, more } = self;
        let Some(more) = more else {
            if berth.is_blank() {
                return Ok(false);
            }
            berth.send(row, slots, slot);
            return Ok(true);
        };
        match more {
            tcp::More::Page => {
                let (_, set) = pass.owner(row).gives(berth.space().count() as usize);
                berth.send(row, Self::told(slot, slots, set), slot);
            }
            tcp::More::Load(load) => {
                use crate::io::tcp::PIECE;
                let size = berth.space().count() as usize + load.as_ref().len();
                let hold = match berth.hold() {
                    Ok(hold) => hold,
                    Err(berth) => {
                        let more = Some(tcp::More::Load(load));
                        return Err((Self { berth, more }, slots));
                    }
                };
                if size <= PIECE {
                    hold.send(row, load, slots, slot);
                } else {
                    let (most, set) = pass.owner(row).gives(size);
                    hold.piece(row, load, most, Self::told(slot, slots, set), slot);
                }
            }
        }
        Ok(true)
    }

    fn told<'q>(
        slot: queue::Slot<'d>,
        slots: queue::Slots<'q, 'd, queue::Two>,
        set: Option<queue::Set>,
    ) -> queue::Slots<'q, 'd, queue::One> {
        match set {
            Some(set) => slots.set(slot, set),
            None => slots.skip(),
        }
    }

    /// the end of any other turn; the kernel hears at the end of the pass how much it may hold
    #[inline(always)]
    pub(crate) fn send<'q, C: queue::More>(
        self,
        (row, slot): (u32, queue::Slot<'d>),
        slots: queue::Slots<'q, 'd, C>,
        pass: &io::Pass<'d>,
    ) -> Went<'q, 'w, 'd, N, P, C> {
        let Self { mut berth, more } = self;
        let mut size = berth.space().count() as usize;
        if more.is_none() && size == 0 {
            return Ok((false, slots.skip()));
        }
        let owner = pass.owner(row);
        let Some(tcp::More::Load(load)) = more else {
            owner.gave(size);
            if more.is_some() {
                owner.widen();
            }
            return Ok((true, berth.send(row, slots, slot)));
        };
        size += load.as_ref().len();
        match berth.hold() {
            Ok(hold) => {
                let most = owner.room(size);
                owner.gave(most.min(size));
                owner.widen();
                Ok((true, hold.piece(row, load, most, slots, slot)))
            }
            Err(berth) => {
                let more = Some(tcp::More::Load(load));
                Err((Self { berth, more }, slots))
            }
        }
    }
}
