mod arena;
mod failure;
mod lane;
mod pending;
mod push;
mod receiver;
mod storage;

pub use arena::Arena;
pub use failure::Failure;
pub use lane::Lane;
pub use pending::Pending;
pub use push::Push;
pub use receiver::Receiver;
pub use storage::Storage;

use crate::reply::{
    self,
    retain::Wake,
    usage::{ValueAmount, amount},
};
use dope::{
    core::driver::{route::Identity, schedule::ready::wake::Address},
    manifold::client::conn,
};
use o3::{
    base::{cell::region, num::bounded},
    depot::queue::{links, pool::fair::credit},
    mem::{Return, rc, slot},
};
use std::{
    mem::{replace, size_of},
    num::NonZero,
    ops::ControlFlow,
    task,
};

pub trait Replies {
    type Receipt<const N: usize>;
    type Pending<const N: usize>;
    type Cursor<'a, const N: usize>
    where
        Self: 'a;
    type Current<'a>
    where
        Self: 'a;
}

impl<'s, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize, P> Replies
    for &'s Arena<'d, D, A, E, K, ONE, KINDS, P>
{
    type Cursor<'a, const N: usize>
        = credit::Cursor<
        'a,
        's,
        'd,
        P,
        reply::Record<'d, E, K, KINDS>,
        Wake<'d>,
        N,
        reply::Items<D, A, ONE>,
    >
    where
        Self: 'a;
    type Current<'a>
        = credit::Current<
        'a,
        's,
        'd,
        P,
        reply::Record<'d, E, K, KINDS>,
        Wake<'d>,
        reply::Items<D, A, ONE>,
    >
    where
        Self: 'a;
    type Receipt<const N: usize> = reply::Receipt<'s, 'd, D, A, E, K, ONE, KINDS, P, N>;
    type Pending<const N: usize> = credit::Pending<
        's,
        'd,
        P,
        reply::Record<'d, E, K, KINDS>,
        Wake<'d>,
        N,
        reply::Items<D, A, ONE>,
    >;
}

type Gate<'d> = region::Token<region::Identity<'d>>;
type Single<'s, 'd, D, A, E, K, const N: usize, P> =
    credit::Receipt<'s, 'd, P, reply::Record<'d, E, K, N>, Wake<'d>, 0, credit::Items<D, A, false>>;
type PollResult<T, E> = task::Poll<Result<T, E>>;
type PollItem<T, E> = PollResult<Option<T>, E>;
type Tagged<'a, K, T> = Option<(K, &'a T)>;
type Positioned<'a, R> = Option<(usize, Current<'a, R>)>;
type Split<'s, 'd> = credit::Split<'s, 'd, Wake<'d>>;
type Node<'s, 'd, D, A> = credit::Detached<'s, D, A, credit::Claim<'s, 'd, Wake<'d>, A>>;
type Read<'s, 'd, D, A, E> =
    Result<Option<credit::Detached<'s, D, <A as amount::Amount>::Packed, Split<'s, 'd>>>, E>;
type Taken<'p, 's, 'd, D, A, E> =
    task::Poll<ControlFlow<(), slot::Occupied<'p, Read<'s, 'd, D, A, E>>>>;
type Queue<'a, 's, 'd, D, A, const ONE: bool, const DONE: bool = false> =
    credit::ChainMut<'a, 's, 'd, D, A, Wake<'d>, ONE, false, DONE>;

pub struct Cursor<'a, R: Replies + 'a, const N: usize>(R::Cursor<'a, N>);
pub struct Current<'a, R: Replies + 'a>(R::Current<'a>);

pub struct Tags<R> {
    arena: R,
    next: u32,
}

impl<'d, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize, P>
    Tags<&mut Arena<'d, D, A, E, K, ONE, KINDS, P>>
{
    pub fn pop(&mut self) -> Tagged<'_, K, Arena<'d, D, A, E, K, ONE, KINDS, P>> {
        let tag = self.arena.installed.pop_tag(&mut self.next)?;
        Some((tag, self.arena))
    }
}

impl<
    'a,
    's: 'a,
    'd,
    D,
    A: amount::Amount,
    E,
    K,
    const ONE: bool,
    const KINDS: usize,
    P,
    const N: usize,
> Cursor<'a, &'s Arena<'d, D, A, E, K, ONE, KINDS, P>, N>
{
    pub fn new(
        group: slot::Occupied<'a, reply::Receipt<'s, 'd, D, A, E, K, ONE, KINDS, P, N>>,
    ) -> Self {
        Self(credit::Cursor::new(group))
    }

    pub fn current(&mut self) -> Positioned<'_, &'s Arena<'d, D, A, E, K, ONE, KINDS, P>> {
        self.0
            .current()
            .map(|(position, current)| (position, Current(current)))
    }

    pub fn retire(&mut self) {
        while let Some((index, current)) = self.0.current() {
            let receipt = current.take();
            if index == N {
                let route = receipt.route();
                receipt.defer();
                route.data().return_item(());
                break;
            }
            receipt.defer();
        }
    }
}

impl<'s, 'd, D, A: ValueAmount, E, K, const KINDS: usize, P>
    Current<'_, &'s Arena<'d, D, A, E, K, true, KINDS, P>>
{
    pub fn take(self) -> Receiver<&'s Arena<'d, D, A, E, K, true, KINDS, P>> {
        Receiver(self.0.take())
    }

    pub fn poll_take<'p, F: From<E> + From<rc::Error>>(
        self,
        token: &mut Gate<'d>,
        wake: Address<'d>,
        place: slot::Vacant<'p, Read<'s, 'd, D, A, F>>,
    ) -> Taken<'p, 's, 'd, D, A, F> {
        let (state, _, mut queue) = match self.0.get().try_done(token) {
            Ok(parts) => parts,
            Err(state) => return state.wait(Some(wake)),
        };
        let outcome = state.result(&mut queue);
        let receiver = self.take();
        if matches!(outcome, Ok(ControlFlow::Break(()))) {
            let _ = queue.refund_count();
            let _release = receiver.0.retire(token).complete();
            return task::Poll::Ready(ControlFlow::Break(()));
        }
        let result = outcome.map_err(F::from).and_then(|_end| {
            queue
                .front()
                .map(credit::Front::try_hold)
                .transpose()
                .map_err(F::from)
        });
        receiver.retire();
        task::Poll::Ready(ControlFlow::Continue(place.insert(result)))
    }
}

pub struct State<'d, E> {
    pub(in crate::reply) signal: Signal<'d>,
    pub(in crate::reply) end: End<E>,
}

impl<'d, E> State<'d, E> {
    pub(in crate::reply) const fn new(wake: Option<Address<'d>>) -> Self {
        Self {
            signal: Signal::new(wake),
            end: End::Open,
        }
    }

    fn wait<T>(&mut self, wake: Option<Address<'d>>) -> task::Poll<T> {
        if let Some(wake) = wake {
            self.signal.register(wake);
        }
        task::Poll::Pending
    }

    fn end<D, A: credit::Packed, const ONE: bool, const DONE: bool>(
        &mut self,
        queue: &mut Queue<'_, '_, 'd, D, A, ONE, DONE>,
        wake: Option<Address<'d>>,
    ) -> PollResult<ControlFlow<()>, E> {
        if matches!(self.end, End::Open | End::Drained) {
            return self.wait(wake);
        }
        task::Poll::Ready(self.result(queue))
    }

    fn result<D, A: credit::Packed, const ONE: bool, const DONE: bool>(
        &mut self,
        queue: &mut Queue<'_, '_, 'd, D, A, ONE, DONE>,
    ) -> Result<ControlFlow<()>, E> {
        match self.end.take() {
            End::Acknowledged => Ok(ControlFlow::Break(())),
            End::Failed(error) => {
                queue.refund();
                Err(error)
            }
            _ => Ok(ControlFlow::Continue(())),
        }
    }
}

impl<E> Default for State<'_, E> {
    fn default() -> Self {
        Self::new(None)
    }
}

pub enum End<E> {
    Open,
    Complete,
    Acknowledged,
    Failed(E),
    Drained,
}

impl<E> End<E> {
    fn take(&mut self) -> Self {
        match self {
            Self::Open => Self::Open,
            Self::Complete => Self::Complete,
            Self::Acknowledged => Self::Acknowledged,
            Self::Failed(_) => replace(self, Self::Complete),
            Self::Drained => Self::Drained,
        }
    }
}

pub struct Signal<'region> {
    wake: Option<Address<'region>>,
}

impl<'region> Signal<'region> {
    pub(in crate::reply) const fn new(wake: Option<Address<'region>>) -> Self {
        Self { wake }
    }

    pub fn notify(&mut self) {
        if let Some(wake) = self.wake.take() {
            wake.wake();
        }
    }

    pub(in crate::reply) fn register(&mut self, wake: Address<'region>) {
        self.wake = Some(wake);
    }
}

/// Identity of one lane within a reply arena layout.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct LaneIndex(pub(in crate::reply) bounded::raw::U32<0, { u32::MAX - 1 }>);

impl LaneIndex {
    /// Creates a lane identity for a later arena-capacity check.
    pub const fn new<const INDEX: u32>() -> Self {
        Self(bounded::raw::U32::<0, { u32::MAX - 2 }>::exact::<INDEX>().widen())
    }

    pub const ZERO: Self = Self::new::<0>();

    pub fn from_conn<ID: Identity>(lane: conn::Lane<'_, ID>) -> Self {
        Self(lane.slot().index().widen())
    }

    pub const fn get(self) -> usize {
        self.0.into_usize()
    }
}

impl From<links::Index> for LaneIndex {
    fn from(index: links::Index) -> Self {
        Self(bounded::raw::U32::from_one(index.position()))
    }
}

impl From<LaneIndex> for links::Index {
    fn from(index: LaneIndex) -> Self {
        Self::from(index.0)
    }
}

impl From<bounded::raw::U32<0, { u32::MAX - 2 }>> for LaneIndex {
    fn from(index: bounded::raw::U32<0, { u32::MAX - 2 }>) -> Self {
        Self(index.widen())
    }
}

const _: [(); size_of::<LaneIndex>()] = [(); size_of::<u32>()];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Lane {
        index: LaneIndex,
        capacity: NonZero<u32>,
    },
}

const _: [(); size_of::<Error>()] = [(); 2 * size_of::<u32>()];
#[derive(Clone, Copy)]
enum Retirement {
    Released,
    Entry,
}

pub(in crate::reply) struct Cause<'a, C>(pub(in crate::reply) &'a C);
impl<E> From<()> for End<E> {
    fn from((): ()) -> Self {
        End::Complete
    }
}
impl<'a, E: From<&'a C>, C> From<Cause<'a, C>> for End<E> {
    fn from(cause: Cause<'a, C>) -> Self {
        Self::Failed(cause.0.into())
    }
}
