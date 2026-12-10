use crate::reactor::register::owned;
use dope_sys::{
    io::{Close, Retry as _},
    kernel, memory,
    ring::map::{Storage, Unmap},
    table::token,
};
use o3::mem::slot;

use crate::{
    Ring, error,
    reactor::{
        Held,
        buffers::probe::Canary,
        ring::{self, Session},
        sq,
    },
};

type Occupied<T, L> = Session<T, Canary<L>, owned::Occupied>;
type Closed<T, L> = <Occupied<T, L> as Close>::State;

pub struct Released<T: token::Codec, L: memory::raw::Canary, P> {
    primary: P,
    state: State<T, L>,
}

enum State<T: token::Codec, L: memory::raw::Canary> {
    Raw(Held<ring::Closing<T>, owned::Occupied>),
    Session(Closed<T, L>),
}

impl<T: token::Codec, L: memory::raw::Canary, P: Copy> Released<T, L, P> {
    pub fn raw(ring: Ring<T>, file: owned::Occupied, primary: P) -> Result<(P, sq::Fixed), Self> {
        let slot = file.slot();
        match ring.try_close() {
            Ok(()) => Ok((primary, slot)),
            Err(ring) => Err(Self {
                primary,
                state: State::Raw(Held::new(ring, file)),
            }),
        }
    }

    pub(in crate::reactor::ring) fn session(
        session: Occupied<T, L>,
        primary: P,
    ) -> Result<(P, sq::Fixed), Self> {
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

impl<T: token::Codec, L: memory::raw::Canary, P: Copy> memory::Cleanup<(P, sq::Fixed)>
    for Released<T, L, P>
{
    type Error = Storage<kernel::Errno<error::Unmap>>;

    fn primary(&self) -> (P, sq::Fixed) {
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
        mut report: impl FnMut(Self::Error),
    ) -> Result<(P, sq::Fixed), slot::Occupied<'p, Self>> {
        let (Self { primary, state }, slot) = state.take();
        match state {
            State::Raw(state) => Self::finish(state, primary, State::Raw, &mut report),
            State::Session(state) => Self::finish(state, primary, State::Session, &mut report),
        }
        .map_err(|state| slot.insert(state))
    }
}

impl<T: token::Codec, L: memory::raw::Canary, P: Copy> Released<T, L, P> {
    fn finish<S: Unmap<Error = kernel::Errno<error::Unmap>>>(
        state: Held<S, owned::Occupied>,
        primary: P,
        retain: impl FnOnce(Held<S, owned::Occupied>) -> State<T, L>,
        report: &mut impl FnMut(Storage<kernel::Errno<error::Unmap>>),
    ) -> Result<(P, sq::Fixed), Self> {
        let slot = state.slot();
        let (owner, cause) = state.recover().into_parts();
        report(cause.into());
        let state = match owner.try_close() {
            Ok(()) => return Ok((primary, slot)),
            Err(state) => state,
        };
        Err(Self {
            primary,
            state: retain(state),
        })
    }
}
