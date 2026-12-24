use crate::{
    ask::{self, flow, part},
    sealed::number,
    time,
};
use dope_manifold::desk;
use std::{marker, pin, task};

/// a connection held for several questions
pub struct Hold<U>(ask::Seat<U>);

pub struct On<'h>(u32, number::Number, marker::PhantomData<&'h ()>);

pub struct Start<P>(pub(crate) P);

impl<U: desk::Pool> ask::Pick<U> for On<'_> {
    type Held = ();

    fn on(&self) -> Option<(u32, number::Number)> {
        Some((self.0, self.1))
    }

    fn hold(_: ask::Handle<U>, _: u32, _: &mut ask::Owner) {}
}

impl<U: desk::Pool> ask::Pick<U> for Start<U::Pin> {
    type Held = Hold<U>;

    fn pin(&self) -> Option<U::Pin> {
        Some(self.0)
    }

    fn hold(to: ask::Handle<U>, place: u32, owner: &mut ask::Owner) -> Hold<U> {
        Hold(ask::Seat::new(to, place, &mut owner.holds, false))
    }
}

#[pin_project::pin_project]
#[must_use = "a question does nothing unless it is awaited"]
pub struct Keep<U: desk::Pool, S: ask::Shape<U>>(#[pin] pub(crate) ask::Ask<U, S, Start<U::Pin>>);

impl<U: desk::Pool<Query: Clone>, S: ask::Shape<U>> crate::Op for Keep<U, S> {
    type Output = Result<(Hold<U>, S::Owned), S::Error>;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        use crate::ask::Live;
        use std::task::ready;
        let Live(seat, held) = ready!(self.project().0.poll(turn))?;
        let view = seat.lend::<S>(turn, crate::Loan::HERE)?;
        task::Poll::Ready(Ok((held, S::to_owned(view)?)))
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> time::Late<Self::Output> {
        self.project().0.over(turn).failed()
    }

    fn is_kept(&self) -> bool {
        self.0.shape.is_kept()
    }
}

/// the last question on a held connection
#[pin_project::pin_project]
pub struct Last<U: desk::Pool, S: ask::Shape<U>>(#[pin] ask::Ask<U, S, On<'static>>, Hold<U>);

impl<U: desk::Pool<Query: Clone>, S: ask::Shape<U>> part::Try for Last<U, S> {
    type Kind = part::Lends;
    type Part = ask::Seat<U>;
    type Good<'l> = S::View<'l>;
    type Owned = S::Owned;
    type Bad = S::Error;

    fn step(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<ask::Seat<U>, S::Error>> {
        self.project().0.step(turn)
    }

    fn lend<'l>(
        seat: ask::Seat<U>,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> Result<S::View<'l>, S::Error> {
        seat.lend::<S>(turn, loan)
    }

    fn to_owned(view: S::View<'_>) -> Result<S::Owned, S::Error> {
        S::to_owned(view)
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> time::Late<S::Error> {
        self.project().0.late(turn)
    }

    fn is_kept(&self) -> bool {
        self.0.is_kept()
    }
}

impl<U> Hold<U> {
    /// wakes the connection after this poll; for a `drop`, which has no turn
    pub fn wake(&self) {
        self.0.wake();
    }
}

impl<U: desk::Pool<Query: Clone>> Hold<U> {
    fn on(&self) -> On<'_> {
        On(self.0.place, self.0.id, marker::PhantomData)
    }

    pub fn ask<'h, S: ask::Shape<U>>(
        &'h self,
        query: U::Query,
        shape: S,
    ) -> ask::Asked<ask::Ask<U, S, On<'h>>> {
        ask::Ask::new(self.0.to, query, shape, self.on()).into()
    }

    pub fn last<S: ask::Shape<U>>(self, query: U::Query, shape: S) -> ask::Asked<Last<U, S>> {
        let on = On(self.0.place, self.0.id, marker::PhantomData);
        Last(ask::Ask::new(self.0.to, query, shape, on), self).into()
    }

    pub fn flow<'h, P: flow::Piece<U>>(
        &'h self,
        query: U::Query,
        piece: P,
    ) -> flow::Flow<U, P, On<'h>> {
        flow::Flow::new(self.0.to, query, piece, self.on())
    }
}
