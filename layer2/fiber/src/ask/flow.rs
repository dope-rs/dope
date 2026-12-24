use crate::{
    ask::{self, part},
    sealed, time,
};
use dope_manifold::desk;
use std::{pin, task};

/// how a long answer is read in pieces
pub trait Piece<U: desk::Pool>: Sized {
    type Up: ask::Up<U, Self, Self::Error>;
    type View<'l>;
    type Owned;
    type Error: From<U::Fault> + From<time::Elapsed> + From<ask::Full>;

    /// the length of the first piece, once it is complete
    fn size(bytes: &[u8]) -> Result<Option<usize>, Self::Error>;
    fn view<'l>(bytes: &'l [u8]) -> Result<Self::View<'l>, Self::Error>;
    fn to_owned(view: Self::View<'_>) -> Result<Self::Owned, Self::Error>;
    /// the end of the answer, with the bytes behind the last piece
    fn end(reply: U::Reply, rest: &[u8]) -> Result<(), Self::Error>;
}

#[must_use = "a flow asks nothing unless its `next` is awaited"]
pub struct Flow<U: desk::Pool, P: Piece<U>, A: ask::Pick<U>>(State<U, P, A>);

type Rest<U, P> = <<P as Piece<U>>::Up as ask::Up<U, P, <P as Piece<U>>::Error>>::Rest;

enum State<U: desk::Pool, P: Piece<U>, A: ask::Pick<U>> {
    New {
        to: ask::Handle<U>,
        query: U::Query,
        piece: P,
        pick: A,
    },
    Read {
        live: ask::Live<U, A>,
        query: U::Query,
        piece: P,
        pick: A,
        rest: Rest<U, P>,
    },
    Over,
}

pub struct Next<'a, U: desk::Pool, P: Piece<U>, A: ask::Pick<U>>(Option<&'a mut Flow<U, P, A>>);

impl<U, P, A> Flow<U, P, A>
where
    U: desk::Pool<Query: Clone>,
    P: Piece<U>,
    A: ask::Pick<U>,
{
    pub(crate) fn new(to: ask::Handle<U>, query: U::Query, piece: P, pick: A) -> Self {
        Self(State::New {
            to,
            query,
            piece,
            pick,
        })
    }

    pub fn next<'a>(&'a mut self) -> ask::Asked<Next<'a, U, P, A>> {
        Next(Some(self)).into()
    }

    pub fn ready(&mut self) -> Ready<'_, U, P, A> {
        Ready(self)
    }

    fn front(&mut self, turn: &mut crate::Turn<'_>) -> task::Poll<Result<bool, P::Error>> {
        use crate::ask::Up;
        loop {
            use std::mem::replace;
            let (seat, query, piece, rest) = match &mut self.0 {
                State::Over => return task::Poll::Ready(Ok(false)),
                State::New {
                    to,
                    query,
                    piece,
                    pick,
                } => {
                    let to = (*to, false);
                    let (live, rest) =
                        ask::Live::open::<P, P::Up, P::Error>(to, turn, query, pick, piece)?;
                    if let State::New {
                        query, piece, pick, ..
                    } = replace(&mut self.0, State::Over)
                    {
                        self.0 = State::Read {
                            live,
                            query,
                            piece,
                            pick,
                            rest,
                        };
                    }
                    return task::Poll::Pending;
                }
                State::Read {
                    live,
                    query,
                    piece,
                    rest,
                    ..
                } => (&live.0, query, piece, rest),
            };
            let near = ask::Here::new(turn, seat.to).ok_or(ask::Full(0))?;
            let (wait, owner) = seat.find(near.places).ok_or(ask::Full(0))?;
            match wait.look(near.desk) {
                desk::Look::Idle(_) => return task::Poll::Ready(Err(ask::Full(0).into())),
                desk::Look::Busy(busy) => {
                    let bytes = busy.bytes();
                    if P::size(bytes)?.is_some() {
                        return task::Poll::Ready(Ok(true));
                    }
                    if !U::ENDLESS && !bytes.is_empty() && bytes.len() == U::most(query) as usize {
                        use dope_manifold::desk::Miss;
                        return task::Poll::Ready(Err(U::Fault::from(Miss::Long).into()));
                    }
                    P::Up::more(piece, rest, near.desk, wait, near.wake)?;
                    return task::Poll::Pending;
                }
                desk::Look::Done(answer, mut busy) => {
                    if let &Err(fault) = answer {
                        if !busy.is_again() {
                            return task::Poll::Ready(Err(fault.into()));
                        }
                        if let State::Read {
                            live,
                            mut query,
                            piece,
                            pick,
                            ..
                        } = replace(&mut self.0, State::Over)
                        {
                            U::again(&mut query);
                            self.0 = State::New {
                                to: live.0.to,
                                query,
                                piece,
                                pick,
                            };
                        }
                        continue;
                    }
                    if P::size(busy.bytes())?.is_some() {
                        return task::Poll::Ready(Ok(true));
                    }
                    let rest = sealed::loan::show(&mut busy, None, crate::Loan::HERE);
                    busy.end();
                    if let State::Read { live, .. } = replace(&mut self.0, State::Over) {
                        live.0.spend(&mut owner.0);
                    }
                    let reply = wait.take(near.desk).ok_or(ask::Full(0))?;
                    P::end(reply, rest)?;
                    return task::Poll::Ready(Ok(false));
                }
            }
        }
    }

    fn read<'l>(
        &mut self,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> Option<Result<P::View<'l>, P::Error>> {
        let State::Read { live, .. } = &self.0 else {
            return None;
        };
        let near = ask::Here::new(turn, live.0.to)?;
        let (wait, _) = live.0.find(near.places)?;
        let bytes = match wait.look(near.desk) {
            desk::Look::Busy(mut busy) => {
                let bytes = piece::<U, P>(&mut busy, loan)?;
                busy.more(bytes.len() as u32);
                bytes
            }
            desk::Look::Done(Ok(_), mut busy) => piece::<U, P>(&mut busy, loan)?,
            _ => return None,
        };
        Some(P::view(bytes))
    }
}

fn piece<'l, U: desk::Pool, P: Piece<U>>(
    busy: &mut desk::Busy<'_, '_, '_, U>,
    loan: crate::Loan<'l>,
) -> Option<&'l [u8]> {
    let size = P::size(busy.bytes()).ok()??;
    Some(sealed::loan::show(busy, Some(size), loan))
}

#[must_use = "an operation does nothing unless it is awaited"]
pub struct Ready<'a, U: desk::Pool, P: Piece<U>, A: ask::Pick<U>>(&'a mut Flow<U, P, A>);

impl<U, P, A> crate::Op for Ready<'_, U, P, A>
where
    U: desk::Pool<Query: Clone>,
    P: Piece<U>,
    A: ask::Pick<U>,
{
    type Output = Result<(), P::Error>;

    fn poll(
        mut self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<(), P::Error>> {
        use std::task::ready;
        let result = ready!(self.0.front(turn));
        if result.is_err() {
            self.0.0 = State::Over;
        }
        task::Poll::Ready(result.map(|_there| ()))
    }
}

impl<'a, U, P, A> part::Try for Next<'a, U, P, A>
where
    U: desk::Pool<Query: Clone>,
    P: Piece<U>,
    A: ask::Pick<U>,
{
    type Kind = part::Lends;
    type Part = Option<&'a mut Flow<U, P, A>>;
    type Good<'l> = Option<P::View<'l>>;
    type Owned = Option<P::Owned>;
    type Bad = P::Error;

    fn step(
        mut self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<Self::Part, P::Error>> {
        let Some(flow) = self.0.take() else {
            return task::Poll::Ready(Ok(None));
        };
        match flow.front(turn) {
            task::Poll::Pending => {
                self.0 = Some(flow);
                task::Poll::Pending
            }
            task::Poll::Ready(Err(error)) => {
                flow.0 = State::Over;
                task::Poll::Ready(Err(error))
            }
            task::Poll::Ready(Ok(there)) => task::Poll::Ready(Ok(there.then_some(flow))),
        }
    }

    fn lend<'l>(
        part: Self::Part,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> Result<Self::Good<'l>, P::Error> {
        let Some(flow) = part else {
            return Ok(None);
        };
        flow.read(turn, loan).ok_or(ask::Full(0))?.map(Some)
    }

    fn to_owned(piece: Self::Good<'_>) -> Result<Self::Owned, P::Error> {
        piece.map(P::to_owned).transpose()
    }

    fn look<'l>(
        mut self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> task::Poll<Result<Self::Good<'l>, P::Error>> {
        use crate::ask::part::look;
        if let Some(flow) = &mut self.0
            && let Some(piece) = flow.read(turn, loan)
        {
            return task::Poll::Ready(piece.map(Some));
        }
        look(self, turn, loan)
    }
}
