use crate::time;
use dope_manifold::{desk, keep};
use std::{pin, task};

mod asked;
pub mod flow;
mod full;
pub mod hold;
pub mod part;
mod pick;
mod port;
mod sealed;
mod seat;
mod shape;
mod table;

pub use asked::Asked;
pub use full::Full;
pub use pick::any::Any;
pub(crate) use pick::{At, Live, Pick};
pub use port::{Port, handle::Handle, ports::Ports};
pub(crate) use sealed::reach::Reach;
pub(crate) use seat::{Left, here::Here};
pub use seat::{Seat, owner::Owner};
pub(crate) use shape::up::Up;
pub use shape::{
    Shape,
    note::Note,
    up::{Bare, Noted},
};
pub(crate) use table::places::Places;
pub use table::{Table, asks::Asks};

pub(crate) type Place<'d, U, I = ()> = (desk::Wait<'d, U, I>, keep::Plain<Owner>);

type Rest<U, S> = <<S as Shape<U>>::Up as Up<U, S, <S as Shape<U>>::Error>>::Rest;

pub struct Ask<U: desk::Pool, S: Shape<U>, A: Pick<U>> {
    to: Handle<U>,
    query: U::Query,
    shape: S,
    pick: A,
    seat: Stand<Live<U, A>>,
    rest: Rest<U, S>,
}

impl<U: desk::Pool, S: Shape<U>, A: Pick<U>> Unpin for Ask<U, S, A> {}

enum Stand<L> {
    New,
    Live(L),
    Gone,
}

impl<L> Stand<L> {
    fn take(&mut self) -> Option<L> {
        use std::mem::replace;
        match replace(self, Self::Gone) {
            Self::Live(live) => Some(live),
            Self::New | Self::Gone => None,
        }
    }
}

impl<U: desk::Pool<Query: Clone>, S: Shape<U>, A: Pick<U>> Ask<U, S, A> {
    pub(crate) fn new(to: Handle<U>, query: U::Query, shape: S, pick: A) -> Self {
        Self {
            to,
            query,
            shape,
            pick,
            seat: Stand::New,
            rest: Rest::<U, S>::default(),
        }
    }

    pub(crate) fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<Live<U, A>, S::Error>> {
        let this = self.get_mut();
        let seat = this.seat.take();
        this.goes(seat, turn)
    }

    /// continues the question of `seat`, else asks it, again after a retry
    fn goes(
        &mut self,
        seat: Option<Live<U, A>>,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<Live<U, A>, S::Error>> {
        if let Some(live) = seat {
            use dope_manifold::desk::Look;
            let near = Here::new(turn, live.0.to).ok_or(Full(0))?;
            let (wait, owner) = live.0.find(near.places).ok_or(Full(0))?;
            match wait.look(near.desk) {
                Look::Idle(_) => return task::Poll::Ready(Err(Full(0).into())),
                Look::Busy(_) => {
                    S::Up::more(&self.shape, &mut self.rest, near.desk, wait, near.wake)?;
                    self.seat = Stand::Live(live);
                    return task::Poll::Pending;
                }
                Look::Done(answer, busy) => match *answer {
                    Ok(_) => {
                        if self.shape.is_kept() {
                            turn.keep();
                        }
                        return task::Poll::Ready(Ok(live));
                    }
                    Err(fault) => {
                        let again = busy.is_again();
                        let is_open = busy.is_whole() && self.shape.is_kept();
                        busy.end();
                        live.0.spend(&mut owner.0);
                        if is_open {
                            turn.keep();
                        }
                        if !again {
                            return task::Poll::Ready(Err(if is_open {
                                self.shape.open(Some(fault))
                            } else {
                                fault.into()
                            }));
                        }
                        U::again(&mut self.query);
                        self.shape.again();
                    }
                },
            }
        }
        let to = (self.to, self.shape.is_kept());
        let (live, rest) =
            Live::open::<S, S::Up, S::Error>(to, turn, &self.query, &self.pick, &self.shape)?;
        self.seat = Stand::Live(live);
        self.rest = rest;
        task::Poll::Pending
    }
}

impl<U: desk::Pool, S: Shape<U>, A: Pick<U>> Ask<U, S, A> {
    pub(crate) fn over(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
    ) -> time::Late<S::Error> {
        let is_out = self.shape.is_kept()
            && match &self.seat {
                Stand::New => false,
                Stand::Gone => true,
                Stand::Live(live) => live.0.is_whole(turn),
            };
        if is_out {
            time::Late::Told(self.shape.open(None))
        } else {
            time::Late::Unsent
        }
    }
}

impl<U, S, A> part::Try for Ask<U, S, A>
where
    U: desk::Pool<Query: Clone>,
    S: Shape<U>,
    A: Pick<U, Held = ()>,
{
    type Kind = part::Lends;
    type Part = Seat<U>;
    type Good<'l> = S::View<'l>;
    type Owned = S::Owned;
    type Bad = S::Error;

    fn step(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<Self::Part, S::Error>> {
        self.poll(turn).map_ok(|live| live.0)
    }

    fn lend<'l>(
        seat: Seat<U>,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> Result<S::View<'l>, S::Error> {
        seat.lend::<S>(turn, loan)
    }

    fn to_owned(view: S::View<'_>) -> Result<S::Owned, S::Error> {
        S::to_owned(view)
    }

    fn look<'l>(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> task::Poll<Result<S::View<'l>, S::Error>> {
        use std::task::ready;
        let this = self.get_mut();
        let mut live = this.seat.take();
        if let Some(Live(seat, held)) = live {
            match seat.take(turn, loan) {
                Ok((reply, bytes)) => {
                    if this.shape.is_kept() {
                        turn.keep();
                    }
                    return task::Poll::Ready(S::view(reply, bytes));
                }
                Err(seat) => live = Some(Live(seat, held)),
            }
        }
        let Live(seat, ()) = ready!(this.goes(live, turn))?;
        task::Poll::Ready(seat.lend::<S>(turn, loan))
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> time::Late<S::Error> {
        self.over(turn)
    }

    fn is_kept(&self) -> bool {
        self.shape.is_kept()
    }
}
