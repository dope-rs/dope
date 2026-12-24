use crate::{
    ask::{self, part},
    several::sealed::pinned,
    time,
};
use std::{error, fmt, pin, task};

mod beside;
mod flat;
mod hits;
mod join;
mod near;
mod nest;
mod piece;
mod row;
mod sealed;
mod tryjoin;
mod two;

pub use beside::Beside;
pub use flat::Flat;
pub use hits::Hits;
pub use join::Join;
pub use near::Near;
pub use nest::Nest;
pub(crate) use piece::Piece;
pub use row::Row;
pub use tryjoin::TryJoin;
pub use two::Two;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Either<L, R> {
    Left(L),
    Right(R),
}

impl<L: fmt::Display, R: fmt::Display> fmt::Display for Either<L, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Left(left) => left.fmt(f),
            Self::Right(right) => right.fmt(f),
        }
    }
}

impl<L: error::Error, R: error::Error> error::Error for Either<L, R> {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Left(left) => left.source(),
            Self::Right(right) => right.source(),
        }
    }
}

#[pin_project::pin_project]
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Select<A, B>(#[pin] pub(crate) Option<A>, #[pin] pub(crate) Option<B>);

fn first<'l, A: crate::Await, B: crate::Await>(
    both: pin::Pin<&mut Select<A, B>>,
    turn: &mut crate::Turn<'_>,
    loan: crate::Loan<'l>,
) -> task::Poll<Either<A::Output<'l>, B::Output<'l>>> {
    let mut this = both.project();
    if let Some(left) = this.0.as_mut().as_pin_mut()
        && let task::Poll::Ready(value) = left.look(turn, loan)
    {
        this.1.set(None);
        return task::Poll::Ready(Either::Left(value));
    }
    if let Some(right) = this.1.as_pin_mut()
        && let task::Poll::Ready(value) = right.look(turn, loan)
    {
        this.0.set(None);
        return task::Poll::Ready(Either::Right(value));
    }
    task::Poll::Pending
}

fn late<F: crate::Op>(
    op: pin::Pin<&mut Option<F>>,
    turn: &mut crate::Turn<'_>,
) -> time::Late<F::Output> {
    match op.as_pin_mut() {
        Some(op) => op.late(turn),
        None => time::Late::Unsent,
    }
}

fn is_kept<F: crate::Op>(op: &Option<F>) -> bool {
    op.as_ref().is_some_and(F::is_kept)
}

impl<A: crate::Op, B: crate::Op> crate::Op for Select<A, B> {
    type Output = Either<A::Output, B::Output>;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        first(self, turn, crate::Loan::HERE)
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> time::Late<Self::Output> {
        let this = self.project();
        match (late(this.0, turn), late(this.1, turn)) {
            (time::Late::Told(value), _) => time::Late::Told(Either::Left(value)),
            (_, time::Late::Told(value)) => time::Late::Told(Either::Right(value)),
            (time::Late::Unsent, time::Late::Unsent) => time::Late::Unsent,
            _ => time::Late::Sent,
        }
    }

    fn is_kept(&self) -> bool {
        is_kept(&self.0) || is_kept(&self.1)
    }
}

type Lent<'l, Q> = Result<<Q as part::Try>::Good<'l>, <Q as part::Try>::Bad>;

impl<Q, B> crate::Await for Select<ask::Asked<Q>, B>
where
    Q: part::Try<Bad: From<time::Elapsed>>,
    B: crate::Await,
{
    type Output<'l> = Either<Lent<'l, Q>, B::Output<'l>>;

    fn look<'l>(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> task::Poll<Self::Output<'l>> {
        first(self, turn, loan)
    }
}

impl<A, Q> crate::Await for Select<A, ask::Asked<Q>>
where
    A: crate::Op,
    Q: part::Try<Bad: From<time::Elapsed>>,
{
    type Output<'l> = Either<A::Output, Lent<'l, Q>>;

    fn look<'l>(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> task::Poll<Self::Output<'l>> {
        first(self, turn, loan)
    }
}

#[pin_project::pin_project]
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Race<A, B>(#[pin] pub(crate) Select<A, B>);

impl<A: crate::Op, B: crate::Op<Output = A::Output>> crate::Op for Race<A, B> {
    type Output = A::Output;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        self.project().0.poll(turn).map(|either| match either {
            Either::Left(value) | Either::Right(value) => value,
        })
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> time::Late<Self::Output> {
        match self.project().0.late(turn) {
            time::Late::Told(Either::Left(value) | Either::Right(value)) => time::Late::Told(value),
            time::Late::Sent => time::Late::Sent,
            time::Late::Unsent => time::Late::Unsent,
        }
    }

    fn is_kept(&self) -> bool {
        self.0.is_kept()
    }
}

#[pin_project::pin_project]
#[must_use = "an operation does nothing unless it is awaited"]
pub struct RaceOk<A, B>(
    #[pin] pub(crate) Option<A>,
    #[pin] pub(crate) Option<B>,
    pub(crate) bool,
);

fn good<T, E, F: crate::Op<Output = Result<T, E>>>(
    mut op: pin::Pin<&mut Option<F>>,
    turn: &mut crate::Turn<'_>,
    is_last: bool,
    kept: &mut bool,
) -> Option<Result<T, E>> {
    let task::Poll::Ready(result) = op.as_mut().as_pin_mut()?.poll(turn) else {
        return None;
    };
    *kept |= is_kept(&op);
    op.set(None);
    (is_last || result.is_ok()).then_some(result)
}

impl<T, E, A, B> crate::Op for RaceOk<A, B>
where
    A: crate::Op<Output = Result<T, E>>,
    B: crate::Op<Output = Result<T, E>>,
{
    type Output = Result<T, E>;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        let mut this = self.project();
        if let Some(result) = good(this.0.as_mut(), turn, this.1.is_none(), this.2) {
            this.1.set(None);
            return task::Poll::Ready(result);
        }
        if let Some(result) = good(this.1.as_mut(), turn, this.0.is_none(), this.2) {
            this.0.set(None);
            return task::Poll::Ready(result);
        }
        task::Poll::Pending
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> time::Late<Self::Output> {
        let this = self.project();
        match (late(this.0, turn), late(this.1, turn)) {
            (time::Late::Told(value), _) | (_, time::Late::Told(value)) => time::Late::Told(value),
            (time::Late::Unsent, time::Late::Unsent) if !*this.2 => time::Late::Unsent,
            _ => time::Late::Sent,
        }
    }

    fn is_kept(&self) -> bool {
        self.2 || is_kept(&self.0) || is_kept(&self.1)
    }
}

#[pin_project::pin_project]
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Now<F>(#[pin] pub(crate) Option<F>);

impl<F: crate::Op> crate::Op for Now<F> {
    type Output = Option<F::Output>;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        let mut op = self.project().0;
        let value = match op.as_mut().as_pin_mut().map(|op| op.poll(turn)) {
            Some(task::Poll::Ready(value)) => Some(value),
            _ => None,
        };
        op.set(None);
        task::Poll::Ready(value)
    }
}

#[pin_project::pin_project]
pub struct Group<F, const N: usize> {
    #[pin]
    rows: [Option<F>; N],
    order: [u32; N],
    len: usize,
    start: usize,
}

impl<F, const N: usize> Default for Group<F, N> {
    fn default() -> Self {
        use std::array::from_fn;
        Self {
            rows: [const { None }; N],
            order: from_fn(|at| at as u32),
            len: 0,
            start: 0,
        }
    }
}

impl<F: crate::Op, const N: usize> Group<F, N> {
    pub const fn len(&self) -> usize {
        self.len
    }

    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn vacant(self: pin::Pin<&mut Self>) -> Option<Vacant<'_, F>> {
        let this = self.project();
        let place = *this.order.get(*this.len)?;
        let row = pinned::pick(this.rows, place as usize)?;
        Some(Vacant { row, len: this.len })
    }

    pub fn next(self: pin::Pin<&mut Self>) -> Next<'_, F, N> {
        Next(self)
    }

    /// `op` with a free place, or one that is done; `op` goes first, and waits while the group is full
    ///
    /// ```
    /// use dope_fiber::{several::{Either, Group}, time::sleep};
    /// use std::{pin::pin, time::Duration};
    ///
    /// #[dope_fiber::fiber]
    /// async fn four() {
    ///     let mut group = pin!(Group::<_, 2>::default());
    ///     let mut done = 0;
    ///     while done < 4 {
    ///         let next = sleep(Duration::from_millis(1));
    ///         match group.as_mut().beside(next).await {
    ///             Either::Left(((), place)) => place.insert(sleep(Duration::from_millis(5))),
    ///             Either::Right(()) => done += 1,
    ///         }
    ///     }
    /// }
    /// ```
    pub const fn beside<O: crate::Op>(self: pin::Pin<&mut Self>, op: O) -> Beside<'_, F, O, N> {
        Beside {
            group: Some(self),
            op,
        }
    }
}

#[must_use = "a place runs nothing before it is filled"]
pub struct Vacant<'a, F> {
    row: pin::Pin<&'a mut Option<F>>,
    len: &'a mut usize,
}

impl<F> Vacant<'_, F> {
    pub fn insert(mut self, op: F) {
        self.row.set(Some(op));
        *self.len += 1;
    }
}

#[must_use = "an operation does nothing unless it is awaited"]
pub struct Next<'a, F, const N: usize>(pin::Pin<&'a mut Group<F, N>>);

impl<F: crate::Op, const N: usize> crate::Op for Next<'_, F, N> {
    type Output = Option<F::Output>;

    fn poll(mut self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        let mut this = self.0.as_mut().project();
        let (len, start) = (*this.len, *this.start);
        if len == 0 {
            return task::Poll::Ready(None);
        }
        for at in (start..len).chain(0..start) {
            let place = this.order[at] as usize;
            if let Some(mut row) = pinned::pick(this.rows.as_mut(), place)
                && let Some(op) = row.as_mut().as_pin_mut()
                && let task::Poll::Ready(value) = op.poll(turn)
            {
                row.set(None);
                this.order[at..len].rotate_left(1);
                *this.len = len - 1;
                *this.start = at;
                return task::Poll::Ready(Some(value));
            }
        }
        task::Poll::Pending
    }
}
