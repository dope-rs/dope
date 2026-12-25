use crate::{
    ask,
    sealed::{number, pile},
};
use dope_manifold::{desk, worker};

pub(crate) mod here;
pub(crate) mod owner;

thread_local! {
    static LEFT: pile::Pile<Left> = const { pile::Pile::new() };
}

/// what is left for the end of the poll
#[derive(PartialEq)]
pub(crate) enum Left {
    Seat(number::Number),
    /// the lane of a hold has something to look at
    Wake(number::Number),
    /// a warning for the log
    Line(String),
}

impl Left {
    pub(crate) fn push(self) {
        LEFT.with(|left| left.push(self));
    }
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

    /// how many bytes its answer has
    pub(crate) fn count(&self, turn: &mut crate::Turn<'_>) -> usize {
        let Some(near) = ask::Here::new(turn, self.to) else {
            return 0;
        };
        let Some((wait, _owner)) = self.find(near.places) else {
            return 0;
        };
        match wait.look(near.desk) {
            desk::Look::Done(_, busy) => busy.bytes().len(),
            _ => 0,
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

impl<U> Seat<U> {
    /// wakes the lane of its hold after this poll
    pub(crate) fn wake(&self) {
        Left::Wake(self.id).push();
    }
}

impl<U> Drop for Seat<U> {
    fn drop(&mut self) {
        Left::Seat(self.id).push();
    }
}

pub(crate) fn is_left() -> bool {
    LEFT.with(|left| !left.is_empty())
}

pub(crate) fn back<'d, H: worker::Host, W: ask::Asks<'d, H>>(work: &mut W, host: &mut H) {
    if is_left() {
        late(work, host);
    }
}

#[cold]
fn late<'d, H: worker::Host, W: ask::Asks<'d, H>>(work: &mut W, host: &mut H) {
    work.clear(host);
    LEFT.with(|left| {
        for left in &**left.all.borrow() {
            if let Left::Line(line) = left {
                use dope_manifold::log::Log as _;
                H::Log::warn(format_args!("{line}"));
            }
        }
        left.clear();
    });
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
            let mut has = |what| {
                let count = left.len();
                left.retain(|left| *left != what);
                left.len() != count
            };
            if owner.holds.is_some_and(|id| has(Left::Wake(id))) {
                wait.wake(pool);
            }
            let free = owner.holds.is_some_and(|id| has(Left::Seat(id)));
            if !owner.asks.is_some_and(|id| has(Left::Seat(id))) && !free {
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
