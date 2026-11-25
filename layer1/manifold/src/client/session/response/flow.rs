use std::{convert::Infallible, mem};

use dope_core::driver::route::Identity;
use response::{Item, Settlement, work};

use crate::client::{
    app::{Pause, Wake},
    session::{self, response, turns},
};

#[derive(Clone, Copy)]
pub enum Entry {
    Resume,
    Chunk,
    Retire,
    Paused,
}

pub enum Start {
    Ready,
    Eof,
    Idle,
    Blocked,
    Yield,
    Close,
    Contract,
    Finishing,
    Finished,
}

#[derive(Clone, Copy)]
pub enum End {
    Continue,
    Close,
}

pub enum Record {
    Done,
    Ready,
    Blocked,
}

/// Response-flow state consumed by the session parser and wake path.
pub trait Policy: Default {
    /// Observes pending work without waking or consuming its owner.
    fn settlement(&self) -> session::Settlement;
    fn record(&mut self, eof: bool, record: Record);
    fn wake(&mut self) -> Wake;
    fn cancel_eof(&mut self);
    fn reset(&mut self);
}

/// Starts one response step in the state that owns its continuation.
pub trait Begin<'d, ID: Identity, N, R>: Policy
where
    N: session::Session<'d, ID>,
    R: response::Plan,
{
    fn begin< A: work::Admission>(
        &mut self,
        owner: &mut N,
        work: &mut A,
        ctx: &mut turns::Context<'_, 'd, N::ConnState, N::Send, ID>,
        entry: Entry,
    ) -> Start;
}

/// Payload-free response continuation state.
pub type State = Pending<Infallible>;

trait Settle<'d, ID: Identity, N: session::Session<'d, ID>, R>: Sized {
    fn settle<A: work::Admission>(
        self,
        state: &mut Pending<Self>,
        owner: &mut N,
        work: &mut A,
        ctx: &mut turns::Context<'_, 'd, N::ConnState, N::Send, ID>,
        eof: bool,
        end: End,
    ) -> Start;
}

impl<'d, ID: Identity, N, R> Settle<'d, ID, N, R> for Infallible
where
    N: session::Session<'d, ID>,
{
    fn settle<A: work::Admission>(
        self,
        _: &mut Pending<Self>,
        _: &mut N,
        _: &mut A,
        _: &mut turns::Context<'_, 'd, N::ConnState, N::Send, ID>,
        _: bool,
        _: End,
    ) -> Start {
        match self {}
    }
}

/// Response continuation state that owns resumable application work.
#[derive(Clone, Copy, Default)]
pub enum Pending<P> {
    #[default]
    Idle,
    InputReady,
    InputBlocked,
    Ready(P),
    Blocked(P),
    CloseReady(P),
    CloseBlocked(P),
    EofInputReady,
    EofInputBlocked,
    EofFinished,
    EofReady(P),
    EofBlocked(P),
}

const _: () = {
    assert!(mem::size_of::<State>() == 1);
    assert!(mem::size_of::<Pending<()>>() == 1);
};

impl<'d, ID: Identity, N, R, P> Begin<'d, ID, N, R> for Pending<P>
where
    N: session::Session<'d, ID>,
    R: response::Plan,
    P: Settle<'d, ID, N, R>,
{
    fn begin< A: work::Admission>(
        &mut self,
        owner: &mut N,
        work: &mut A,
        ctx: &mut turns::Context<'_, 'd, N::ConnState, N::Send, ID>,
        entry: Entry,
    ) -> Start {
        let (item, eof, end) = match (entry, mem::take(self)) {
            (Entry::Chunk | Entry::Resume | Entry::Retire, Self::Idle) => return Start::Ready,
            (Entry::Paused, Self::Idle) => return Start::Idle,
            (Entry::Chunk | Entry::Resume | Entry::Retire, Self::InputReady)
            | (Entry::Retire, Self::InputBlocked) => return Start::Ready,
            (Entry::Resume, Self::EofInputReady | Self::EofFinished)
            | (Entry::Paused, Self::InputReady | Self::InputBlocked) => return Start::Idle,
            (Entry::Chunk, state) => {
                *self = state;
                return Start::Contract;
            }
            (Entry::Retire | Entry::Paused, Self::EofInputReady) => {
                *self = Self::EofFinished;
                return Start::Finishing;
            }
            (Entry::Retire | Entry::Paused, Self::EofFinished) => {
                *self = Self::EofFinished;
                return Start::Finished;
            }
            (Entry::Resume, state @ Self::InputBlocked)
            | (
                _,
                state @ (Self::EofInputBlocked
                | Self::Blocked(_)
                | Self::EofBlocked(_)
                | Self::CloseBlocked(_)),
            ) => {
                *self = state;
                return Start::Blocked;
            }
            (_, Self::Ready(item)) => (item, false, End::Continue),
            (_, Self::EofReady(item)) => (item, true, End::Continue),
            (_, Self::CloseReady(item)) => (item, false, End::Close),
        };
        item.settle(self, owner, work, ctx, eof, end)
    }
}

impl<'d, ID: Identity, N, R, Q> Settle<'d, ID, N, R> for Item<Q>
where
    R: response::Plan<Pending = Q>,
    N: session::Resume<'d, R::Prepared, Q, ID>,
{
    fn settle<A: work::Admission>(
        self,
        state: &mut Pending<Self>,
        owner: &mut N,
        work: &mut A,
        ctx: &mut turns::Context<'_, 'd, N::ConnState, N::Send, ID>,
        eof: bool,
        end: End,
    ) -> Start {
        match (state.store(eof, end, owner.settle(self, work, ctx)), eof, end) {
            (None, _, End::Close) => Start::Close,
            (None, true, End::Continue) => Start::Eof,
            (None, false, End::Continue) => Start::Ready,
            (Some(Pause::Yield), _, _) => Start::Yield,
            (Some(Pause::Blocked), _, _) => Start::Blocked,
        }
    }
}

impl<P> Pending<Item<P>> {
    pub(super) fn store(&mut self, eof: bool, end: End, settlement: Settlement<P>) -> Option<Pause> {
        let (pause, item) = match settlement {
            Settlement::Ready => return None,
            Settlement::Yield(item) => (Pause::Yield, Item::new(item)),
            Settlement::Blocked(item) => (Pause::Blocked, Item::new(item)),
        };
        *self = match (pause, eof, end) {
            (Pause::Yield, _, End::Close) => Self::CloseReady(item),
            (Pause::Yield, true, End::Continue) => Self::EofReady(item),
            (Pause::Yield, false, End::Continue) => Self::Ready(item),
            (Pause::Blocked, _, End::Close) => Self::CloseBlocked(item),
            (Pause::Blocked, true, End::Continue) => Self::EofBlocked(item),
            (Pause::Blocked, false, End::Continue) => Self::Blocked(item),
        };
        Some(pause)
    }
}

impl<P> Policy for Pending<P> {
    fn settlement(&self) -> session::Settlement {
        match self {
            Self::Idle | Self::EofFinished => session::Settlement::Ready,
            Self::InputReady
            | Self::Ready(_)
            | Self::CloseReady(_)
            | Self::EofInputReady
            | Self::EofReady(_) => session::Settlement::Yield,
            Self::InputBlocked
            | Self::Blocked(_)
            | Self::CloseBlocked(_)
            | Self::EofInputBlocked
            | Self::EofBlocked(_) => session::Settlement::Blocked,
        }
    }

    fn record(&mut self, eof: bool, record: Record) {
        *self = match (eof, record) {
            (false, Record::Done) => Self::Idle,
            (false, Record::Ready) => Self::InputReady,
            (false, Record::Blocked) => Self::InputBlocked,
            (true, Record::Done) => Self::EofFinished,
            (true, Record::Ready) => Self::EofInputReady,
            (true, Record::Blocked) => Self::EofInputBlocked,
        };
    }

    fn wake(&mut self) -> Wake {
        match mem::replace(self, Self::Idle) {
            Self::InputBlocked => {
                *self = Self::InputReady;
                Wake::Ready
            }
            Self::Blocked(item) => {
                *self = Self::Ready(item);
                Wake::Ready
            }
            Self::CloseBlocked(item) => {
                *self = Self::CloseReady(item);
                Wake::Ready
            }
            Self::EofInputBlocked => {
                *self = Self::EofInputReady;
                Wake::Ready
            }
            Self::EofBlocked(item) => {
                *self = Self::EofReady(item);
                Wake::Ready
            }
            state => {
                *self = state;
                Wake::Idle
            }
        }
    }

    fn cancel_eof(&mut self) {
        if matches!(self, Self::EofInputBlocked) {
            *self = Self::EofInputReady;
        }
    }

    fn reset(&mut self) {
        *self = Self::Idle;
    }
}
