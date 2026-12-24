use crate::{
    ask,
    sealed::{number, pile},
};
use dope_manifold::desk;

pub(crate) mod here;
pub(crate) mod owner;

thread_local! {
    static LEFT: pile::Pile<number::Number> = const { pile::Pile::new() };
}

pub struct Seat<U> {
    pub(crate) to: ask::Handle<U>,
    pub(crate) place: u32,
    pub(crate) id: number::Number,
}

impl<U: desk::Pool> Seat<U> {
    pub(crate) fn new(
        to: ask::Handle<U>,
        place: u32,
        owner: &mut Option<number::Number>,
        is_kept: bool,
    ) -> Self {
        let id = if is_kept {
            number::Number::kept()
        } else {
            number::Number::next()
        };
        *owner = Some(id);
        Self { to, place, id }
    }

    pub(crate) fn find<'x, 'd>(
        &self,
        places: &'x mut [ask::Place<'d, U>],
    ) -> Option<&'x mut ask::Place<'d, U>> {
        places
            .get_mut(self.place as usize)
            .filter(|place| place.1.0.asks == Some(self.id))
    }

    pub(crate) fn spend(self, owner: &mut ask::Owner) {
        use std::mem::forget;
        owner.asks = None;
        forget(self);
    }

    /// whether all of its question was sent
    pub(crate) fn is_whole(&self, turn: &mut crate::Turn<'_>) -> bool {
        let Some(near) = ask::Here::new(turn, self.to) else {
            return false;
        };
        let Some((wait, _)) = self.find(near.places) else {
            return false;
        };
        match wait.look(near.desk) {
            desk::Look::Busy(busy) => busy.is_whole(),
            desk::Look::Done(_, busy) => busy.is_whole(),
            desk::Look::Idle(_) => false,
        }
    }

    /// its answer, or the seat again
    pub(crate) fn take<'l>(
        self,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> Result<(U::Reply, &'l [u8]), Self> {
        use crate::sealed::loan::show;
        let Some(near) = ask::Here::new(turn, self.to) else {
            return Err(self);
        };
        let Some((wait, owner)) = self.find(near.places) else {
            return Err(self);
        };
        let mut busy = match wait.look(near.desk) {
            desk::Look::Done(Ok(_), busy) => busy,
            _ => return Err(self),
        };
        let bytes = show(&mut busy, None, loan);
        busy.end();
        let Some(reply) = wait.take(near.desk) else {
            return Err(self);
        };
        self.spend(&mut owner.0);
        Ok((reply, bytes))
    }

    pub(crate) fn lend<'l, S: ask::Shape<U>>(
        self,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> Result<S::View<'l>, S::Error> {
        use crate::ask::Full;
        let (reply, bytes) = self.take(turn, loan).map_err(|_seat| Full(0))?;
        S::view(reply, bytes)
    }
}

impl<U> Drop for Seat<U> {
    fn drop(&mut self) {
        LEFT.with(|left| left.push(self.id));
    }
}

pub(crate) fn is_left() -> bool {
    LEFT.with(|left| !left.is_empty())
}

pub(crate) fn back<'d, H, W: ask::Asks<'d, H>>(work: &mut W, host: &mut H) {
    if is_left() {
        late(work, host);
    }
}

#[cold]
fn late<'d, H, W: ask::Asks<'d, H>>(work: &mut W, host: &mut H) {
    work.clear(host);
    LEFT.with(pile::Pile::clear);
}

#[cold]
pub(crate) fn clear<'d, U: desk::Pool, I>(
    places: &mut [ask::Place<'d, U, I>],
    pool: &mut desk::Desk<'d, U>,
) {
    LEFT.with(|left| {
        let mut left = left.all.borrow_mut();
        for (wait, plain) in places {
            let owner = &mut plain.0;
            let mut gone = |id| {
                let at = left.iter().position(|&left| Some(left) == id);
                at.map(|at| left.swap_remove(at)).is_some()
            };
            let free = owner.holds.is_some() && gone(owner.holds);
            if !(owner.asks.is_some() && gone(owner.asks)) && !free {
                continue;
            }
            owner.asks = None;
            match wait.look(pool) {
                desk::Look::Idle(_) => {}
                desk::Look::Busy(busy) => busy.end(),
                desk::Look::Done(_, busy) => busy.end(),
            }
            if free && let desk::Look::Idle(idle) = wait.look(pool) {
                owner.holds = None;
                idle.free(pool);
            }
        }
    });
}
