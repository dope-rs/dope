use crate::reactor::register::owned;
use std::os::fd;

pub(super) use direct::Direct;
use dope_sys::{
    engine::Rejected,
    io::{
        Close,
        reactor::{
            complete::flags::Flow,
            submit::{Control as _, Target as _},
        },
        socket::Domain,
    },
    memory,
    memory::Failure as _,
    probe,
    probe::{Cause, Context as _, State, Stopped, receive, session::Checked},
    table::token,
};

use crate::{
    Backend, Identity, Inspected, ProbeFault, Removed, Ring, Setup, Update,
    reactor::{
        Held,
        buffers::{self, cleanup, probe::Canary},
        op::sockets,
        ring::{
            Active, SetupError, SetupSlot, Stage,
            teardown::Resources,
            wait::{self, Owner, Released, recovery::Recover},
        },
        sq,
    },
    sockets::probe::Pair,
};

mod direct;
mod sealed;

use buffers::CANARY;
const PAYLOADS: [&[u8]; 3] = [b"a", b"b", b"c"];
const SLOT: sq::Fixed = sq::Fixed::ZERO;
type ProbeStop<T> = Stopped<State<(), Identity<T>>, ProbeFault<T>>;

pub struct Session<T, S, F = ()> {
    owner: owned::Buffered<S, CANARY, Ring<T>>,
    file: F,
}

impl<T, S, F> Owner<T> for Session<T, S, F> {
    fn ring(&mut self) -> &mut Ring<T> {
        &mut self.owner
    }
}

impl<T: token::Codec<Context: probe::Context>, L: memory::raw::Canary> Session<T, Canary<L>> {
    pub(crate) fn try_new<'p, P, F>(
        mut ring: Ring<T>,
        recovery: &'p mut SetupSlot<T, L, P>,
    ) -> Result<Self, SetupError<'p, T, L, P, F>>
    where
        P: Copy + From<crate::Primary> + From<memory::Error> + From<Setup>,
        F: From<P>,
    {
        use dope_sys::memory::buffer::canary::raw::Storage as _;
        const {
            assert!(size_of::<Session<T, Canary<L>, Direct>>() == size_of::<Self>());
            assert!(
                size_of::<Active<T, cleanup::Pending, owned::Occupied>>()
                    == size_of::<Session<T, cleanup::Pending, owned::Occupied>>()
                        + align_of::<Session<T, cleanup::Pending, owned::Occupied>>()
            );
            assert!(
                size_of::<Stage<T, cleanup::Pending, owned::Occupied>>()
                    == size_of::<Active<T, cleanup::Pending, owned::Occupied>>()
            );
        }
        let canary = match Canary::new() {
            Ok(canary) => canary,
            Err(error) => {
                return Err(Rejected::from(
                    Resources::open(ring, error).into_result(recovery.cleanup_slot()),
                ));
            }
        };
        let cause = match ring
            .registry()
            .buffer(&mut canary.producer.registration(CANARY))
        {
            Ok(()) => {
                return Ok(Self {
                    owner: owned::Buffered {
                        owner: ring,
                        storage: canary,
                    },
                    file: (),
                });
            }
            Err(cause) => cause,
        };
        Err(Rejected::from(Resources::canary(
            ring,
            Setup::Register(cause).into(),
            canary,
            recovery.cleanup_slot(),
        )))
    }

    pub(crate) fn socket<'p, P, F>(
        mut self,
        recovery: &'p mut SetupSlot<T, L, P>,
    ) -> Result<Self, SetupError<'p, T, L, P, F>>
    where
        P: Copy + From<ProbeFault<T>>,
        F: From<P>,
    {
        let probe = T::Context::SOCKET;
        let entry = sq::Entry::socket(SLOT, Domain::Inet4).user_data(T::probe(probe));
        if let Err(cause) =
            wait::run(self.ring(), &entry, probe).and_then(|done| done.zero().map_err(Cause::Check))
        {
            return Err(Rejected::from(Recover::session(
                self,
                cause.into(),
                recovery.cleanup_slot(),
            )));
        }
        let mut state = Session {
            owner: self.owner,
            file: Direct(()),
        };
        if let Err(stopped) = state.option(T::Context::OPTION) {
            return Err(Rejected::from(Recover::option(
                state,
                stopped.convert(),
                recovery.cleanup_slot(),
            )));
        }
        let probe = T::Context::CLOSE;
        let entry = Backend::close(SLOT, T::probe(probe));
        if let Err(cause) = wait::run(state.ring(), &entry, probe)
            .and_then(|done| done.zero().map_err(Cause::Check))
        {
            return Err(Rejected::from(Recover::socket(
                state,
                cause.into(),
                recovery.cleanup_slot(),
            )));
        }
        Ok(Self {
            owner: state.owner,
            file: (),
        })
    }

    pub(crate) fn receive<'p, P, F>(
        mut self,
        recovery: &'p mut SetupSlot<T, L, P>,
    ) -> Result<Self, SetupError<'p, T, L, P, F>>
    where
        P: Copy
            + From<ProbeFault<T>>
            + From<Inspected<T, L>>
            + From<probe::Syscall<Identity<T>, dope_sys::Errno>>
            + From<probe::Syscall<Identity<T>, probe::Creation>>
            + From<receive::Install<Update>>
            + From<(Identity<T>, receive::Send)>,
        F: From<P> + From<(Removed<T>, sq::Fixed)>,
    {
        'modes: for (mode, probe) in [
            (receive::Mode::Data, T::Context::RECEIVE),
            (receive::Mode::Message, T::Context::MESSAGE),
        ] {
            let pair = match Pair::new() {
                Ok(pair) => pair,
                Err(error) => {
                    let primary = probe::Syscall { probe, error };
                    return Err(Rejected::from(Recover::session(
                        self,
                        primary.into(),
                        recovery.cleanup_slot(),
                    )));
                }
            };
            let file = match self.owner.registry().occupy(SLOT, fd::AsFd::as_fd(&pair)) {
                Ok(file) => file,
                Err(error) => {
                    let primary = receive::Install { mode, error };
                    return Err(Rejected::from(Recover::session(
                        self,
                        primary.into(),
                        recovery.cleanup_slot(),
                    )));
                }
            };
            let mut state = Session {
                owner: self.owner,
                file,
            };
            let stopped = 'probe: {
                let [mut expected, rest @ ..] = PAYLOADS;
                if let Err(cause) = pair.send(expected) {
                    break 'probe Stopped {
                        state: State::Idle(()),
                        cause: (probe, cause).into(),
                    };
                }
                let entry = match mode {
                    receive::Mode::Data => {
                        sq::Entry::recv::<CANARY>(sq::Descriptor::Fixed(state.slot()))
                    }
                    receive::Mode::Message => sq::Entry::recv_msg::<CANARY>(state.slot()),
                };
                let entry = entry.user_data(T::probe(probe));
                if let Err(cause) = wait::submit(state.ring(), &entry, probe) {
                    break 'probe Stopped {
                        state: State::Idle(()),
                        cause: cause.into(),
                    };
                }
                let mut rest = rest.into_iter();
                loop {
                    let checked = match sealed::receive(&mut state, probe, mode, expected) {
                        Ok(checked) => checked,
                        Err(cause) => {
                            break 'probe Stopped {
                                state: State::Active(probe),
                                cause: Inspected::<T, L>::Wait(cause).into(),
                            };
                        }
                    };
                    match checked {
                        (Flow::More, Ok(())) => {}
                        (Flow::More, Err(cause)) => {
                            break 'probe Stopped {
                                state: State::Active(probe),
                                cause: cause.into(),
                            };
                        }
                        (Flow::Last, result) => {
                            break 'probe Stopped {
                                state: State::Idle(()),
                                cause: result.err().unwrap_or(Checked::Terminated(probe)).into(),
                            };
                        }
                    }
                    let Some(next) = rest.next() else { break };
                    expected = next;
                    if let Err(cause) = pair.send(expected) {
                        break 'probe Stopped {
                            state: State::Active(probe),
                            cause: (probe, cause).into(),
                        };
                    }
                }
                if let Err(stopped) = wait::cancel_active(state.ring(), probe) {
                    break 'probe stopped.convert();
                }
                let Session { mut owner, file } = state;
                if let Err(failed) = owner.registry().try_remove(file) {
                    let retained = Session {
                        owner,
                        file: failed.file,
                    };
                    let primary = probe::Removed::Receive {
                        mode,
                        error: failed.failure,
                    };
                    return Err(match Released::session(retained, primary) {
                        Ok(refused) => Rejected::Refused(refused.into()),
                        Err(retained) => recovery.release(retained),
                    });
                }
                self = Self { owner, file: () };
                continue 'modes;
            };
            return Err(Rejected::from(Recover::receive(
                state,
                stopped,
                recovery.cleanup_slot(),
            )));
        }
        Ok(self)
    }

    pub(crate) fn finish<'p, P, F>(
        self,
        recovery: &'p mut SetupSlot<T, L, P>,
    ) -> Result<Ring<T>, SetupError<'p, T, L, P, F>>
    where
        P: Copy + From<crate::Primary> + From<memory::Error> + From<Setup>,
        F: From<P>,
    {
        let Self {
            mut owner,
            file: (),
        } = self;
        if let Err(cause) = owner.owner.registry().unbuffer(CANARY) {
            return Err(Rejected::from(Recover::session(
                Self { owner, file: () },
                Setup::Unregister(cause).into(),
                recovery.cleanup_slot(),
            )));
        }
        let owned::Buffered {
            owner: ring,
            storage: canary,
        } = owner;
        let state = match cleanup::Pending::from(canary).try_close() {
            Ok(()) => return Ok(ring),
            Err(state) => state,
        };
        let primary = state.failure().into();
        Err(recovery.cleanup(Resources::unmap(ring, primary, state)))
    }
}

impl<T: token::Codec, L: memory::raw::Canary> Session<T, Canary<L>, Direct> {
    fn option(&mut self, probe: Identity<T>) -> Result<(), ProbeStop<T>> {
        let entry = sockets::keep_alive(SLOT).user_data(T::probe(probe));
        wait::submit(self.ring(), &entry, probe).map_err(|cause| Stopped {
            state: State::Idle(()),
            cause,
        })?;
        let done = wait::next(self.ring(), probe).map_err(|cause| Stopped {
            state: State::Active(probe),
            cause,
        })?;
        match done.meta().flow() {
            Flow::Last => done.zero().map_err(|cause| Stopped {
                state: State::Idle(()),
                cause: Cause::Check(cause),
            }),
            Flow::More => Err(Stopped {
                state: State::Active(probe),
                cause: Cause::Check(done.unexpected()),
            }),
        }
    }
}

impl<T, S> Session<T, S, owned::Occupied> {
    pub(super) fn slot(&self) -> sq::Fixed {
        self.file.slot()
    }
}

impl<T, S: Into<cleanup::Pending>, F> Session<T, S, F> {
    pub(super) fn into_pending(self) -> Session<T, cleanup::Pending, F> {
        let Self { owner, file } = self;
        Session {
            owner: owned::Buffered {
                owner: owner.owner,
                storage: owner.storage.into(),
            },
            file,
        }
    }
}

impl<T, S: Into<cleanup::Pending>, F> Close for Session<T, S, F> {
    type State = Held<owned::Closing<cleanup::Pending, <Ring<T> as Close>::State>, F>;

    fn try_close(self) -> Result<(), Self::State> {
        let Self { owner, file } = self;
        let owned::Buffered { owner, storage } = owner;
        owned::Closing::close(owner.try_close(), storage.into())
            .map_err(|state| Held::new(state, file))
    }
}
