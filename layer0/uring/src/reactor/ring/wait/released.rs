use crate::reactor::register::owned;
use dope_sys::io::reactor::submit::Slot;
use dope_sys::{
    io::{Close, Retry, reactor::complete},
    kernel, memory,
    ring::map::{Storage, Unmap},
};
use o3::mem::slot;

use crate::{
    Ring, error,
    reactor::{
        Held,
        buffers::probe::Canary,
        ring::{self, Session},
    },
};

type Occupied<T> = Session<T, Canary, owned::Occupied>;
type Closed<T> = <Occupied<T> as Close>::State;

pub struct Released<T: complete::Token, P> {
    primary: P,
    state: State<T>,
}

enum State<T: complete::Token> {
    Raw(Held<ring::Closing<T>, owned::Occupied>),
    Session(Closed<T>),
}

impl<T: complete::Token, P: Copy> Released<T, P> {
    pub fn raw(state: Held<<Ring<T> as Close>::State, owned::Occupied>, primary: P) -> Self {
        Self {
            primary,
            state: State::Raw(state),
        }
    }

    fn finish<S: Retry>(state: Held<S, owned::Occupied>) -> Result<Slot, Held<S, owned::Occupied>> {
        let slot = state.slot();
        state.retry().map(|()| slot)
    }

    pub(in crate::reactor::ring) fn session(
        session: Occupied<T>,
        primary: P,
    ) -> Result<(P, Slot), Self> {
        let slot = session.slot();
        match session.try_close() {
            Ok(()) => Ok((primary, slot)),
            Err(state) => Err(Self {
                primary,
                state: State::Session(state),
            }),
        }
    }
}

impl<T: complete::Token, P: Copy> memory::Cleanup<(P, Slot)> for Released<T, P> {
    type Error = Storage<kernel::Errno<error::Unmap>>;

    fn primary(&self) -> (P, Slot) {
        let slot = match &self.state {
            State::Raw(state) => state.slot(),
            State::Session(state) => state.slot(),
        };
        (self.primary, slot)
    }

    fn failure(&self) -> Self::Error {
        match &self.state {
            State::Raw(state) => state.failure(),
            State::Session(state) => state.failure(),
        }
    }

    fn try_close<'p>(
        state: slot::Occupied<'p, Self>,
    ) -> Result<(P, Slot), slot::Occupied<'p, Self>> {
        let (Self { primary, state }, slot) = state.take();
        match state {
            State::Raw(state) => Self::finish(state).map_err(State::Raw),
            State::Session(state) => Self::finish(state).map_err(State::Session),
        }
        .map(|position| (primary, position))
        .map_err(|state| slot.insert(Self { primary, state }))
    }
}
