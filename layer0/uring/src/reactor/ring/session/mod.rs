use crate::reactor::register::owned;
use std::os::fd;

pub(super) use direct::Direct;
use dope_sys::{
    engine::Rejected,
    io::{
        Close,
        reactor::{
            complete::{self, flags::Flow},
            submit::{Control as _, Target as _},
        },
        socket::Domain,
    },
    memory::{self, Failure as _, buffer},
    probe,
    probe::{Cause, State, Stopped, receive, session::Checked},
};

use crate::{
    Backend, Inspected, Probe, ProbeFault, Ring, Setup, Update,
    reactor::{
        Held,
        buffers::{self, cleanup, probe::Canary},
        op::sockets,
        ring::{
            Active, Probed, SetupSlot, Stage,
            teardown::Resources,
            wait::{self, Owner, Released, recovery::Recovery},
        },
        sq,
    },
    sockets::probe::Pair,
};

mod direct;

use buffers::CANARY;
const PAYLOADS: [&[u8]; 3] = [b"a", b"b", b"c"];
const SLOT: sq::Fixed = sq::Fixed::ZERO;
type Inspection<T, L> = Result<(), Inspected<T, L>>;
type ProbeStop<T> = Stopped<State<(), Probe>, ProbeFault<T>>;

pub struct Session<T, S, F = ()> {
    owner: owned::Buffered<S, CANARY, Ring<T>>,
    file: F,
}

impl<T, S, F> Owner for Session<T, S, F> {
    type Token = T;
    fn ring(&mut self) -> &mut Ring<T> {
        &mut self.owner
    }
}

impl<T: complete::Token, L: buffer::Canary> Session<T, Canary<L>> {
    pub(crate) fn try_new<'p, P, Q>(
        mut ring: Ring<T>,
        recovery: &'p mut SetupSlot<T, L, P, Q>,
    ) -> Probed<'p, T, L, P, Q, Self>
    where
        P: Copy + From<crate::Primary> + From<memory::Error> + From<Setup>,
    {
        use dope_sys::memory::buffer::canary::Storage as _;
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
                let owner = owned::Buffered {
                    owner: ring,
                    storage: canary,
                };
                return Ok((Self { owner, file: () }, recovery));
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

    pub(crate) fn socket<'p, P, Q>(
        mut self,
        recovery: &'p mut SetupSlot<T, L, P, Q>,
    ) -> Probed<'p, T, L, P, Q, Self>
    where
        P: Copy + From<ProbeFault<T>>,
    {
        let probe = Probe::DirectSocket;
        let entry = sq::Entry::socket(SLOT, Domain::Inet4).user_data(probe.token::<T>());
        if let Err(cause) =
            wait::run(self.ring(), &entry, probe).and_then(|done| done.zero().map_err(Cause::Check))
        {
            return Err(Rejected::from(Recovery::session(
                self,
                cause.into(),
                recovery.cleanup_slot(),
            )));
        }
        let mut state = Session {
            owner: self.owner,
            file: Direct(()),
        };
        if let Err(stopped) = state.option(Probe::SocketOption) {
            return Err(Rejected::from(Recovery::option(
                state,
                stopped.convert(),
                recovery.cleanup_slot(),
            )));
        }
        let probe = Probe::CloseDirectSocket;
        let entry = Backend::close(SLOT, probe.token::<T>());
        if let Err(cause) = wait::run(state.ring(), &entry, probe)
            .and_then(|done| done.zero().map_err(Cause::Check))
        {
            return Err(Rejected::from(Recovery::socket(
                state,
                cause.into(),
                recovery.cleanup_slot(),
            )));
        }
        let owner = state.owner;
        Ok((Self { owner, file: () }, recovery))
    }

    pub(crate) fn receive<'p, P, Q>(
        mut self,
        recovery: &'p mut SetupSlot<T, L, P, Q>,
    ) -> Probed<'p, T, L, P, Q, Self>
    where
        P: Copy
            + From<ProbeFault<T>>
            + From<Inspected<T, L>>
            + From<probe::Syscall<Probe, dope_sys::Errno>>
            + From<probe::Syscall<Probe, probe::Creation>>
            + From<receive::Install<Update>>
            + From<(Probe, receive::Send)>,
    {
        'modes: for (mode, probe) in [
            (receive::Mode::Data, Probe::Receive),
            (receive::Mode::Message, Probe::ReceiveMessage),
        ] {
            let pair = match Pair::new() {
                Ok(pair) => pair,
                Err(error) => {
                    let primary = probe::Syscall { probe, error };
                    return Err(Rejected::from(Recovery::session(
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
                    return Err(Rejected::from(Recovery::session(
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
                let entry = entry.user_data(probe.token::<T>());
                if let Err(cause) = wait::submit(state.ring(), &entry, probe) {
                    break 'probe Stopped {
                        state: State::Idle(()),
                        cause: cause.into(),
                    };
                }
                let mut rest = rest.into_iter();
                loop {
                    let checked = match state.inspect(probe, mode, expected) {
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
                        Ok(refused) => Rejected::Removed(refused),
                        Err(retained) => recovery.release(retained),
                    });
                }
                self = Self { owner, file: () };
                continue 'modes;
            };
            return Err(Rejected::from(Recovery::receive(
                state,
                stopped,
                recovery.cleanup_slot(),
            )));
        }
        Ok((self, recovery))
    }

    pub(crate) fn finish<'p, P, Q>(
        self,
        recovery: &'p mut SetupSlot<T, L, P, Q>,
    ) -> Probed<'p, T, L, P, Q, Ring<T>>
    where
        P: Copy + From<crate::Primary> + From<memory::Error> + From<Setup>,
    {
        let Self {
            mut owner,
            file: (),
        } = self;
        if let Err(cause) = owner.owner.registry().unbuffer(CANARY) {
            return Err(Rejected::from(Recovery::session(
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
            Ok(()) => return Ok((ring, recovery)),
            Err(state) => state,
        };
        let primary = state.failure().into();
        Err(recovery.cleanup(Resources::unmap(ring, primary, state)))
    }
}

impl<T: complete::Token, L: buffer::Canary> Session<T, Canary<L>, Direct> {
    fn option(&mut self, probe: Probe) -> Result<(), ProbeStop<T>> {
        let entry = sockets::keep_alive(SLOT).user_data(probe.token::<T>());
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

impl<T: complete::Token, L: buffer::Canary> Session<T, Canary<L>, owned::Occupied> {
    fn inspect(
        &mut self,
        probe: Probe,
        mode: receive::Mode,
        expected: &[u8],
    ) -> Result<(Flow, Inspection<T, L>), ProbeFault<T>> {
        let done = wait::next(self.ring(), probe)?;
        let meta = done.meta();
        let result = match (done.success(), meta.buffer()) {
            (Err(cause), _) => Err(Checked::Wait(Cause::Check(cause))),
            (Ok(_), None) => Err(Checked::MissingBuffer(probe)),
            (Ok(len), Some(buffer)) => self
                .owner
                .storage_mut()
                .inspect(buffer, len.into(), mode, expected)
                .map_err(|failure| Checked::Buffer { probe, failure }),
        };
        Ok((meta.flow(), result))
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
