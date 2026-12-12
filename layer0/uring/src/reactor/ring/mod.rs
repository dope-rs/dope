use crate::reactor::register::owned;
type Invariant<T> = marker::PhantomData<(ThreadBound, fn(T) -> T)>;

use std::{marker, mem, num};

use dope_sys::{
    engine, io,
    io::reactor::complete,
    kernel, memory, probe,
    probe::{Stopped, accept},
    ring::{create, prepare, prepare::inspect},
    table::token::Codec,
};
use enter::Enter;
pub(crate) use map::{axis::Axis, cleanup::Cleanup, closing::Closing};
use o3::{
    base::{marker::ThreadBound, num::bounded},
    mem::{slot, slot::Occupied},
};
pub use outcome::Outcome;
pub use ready::Ready;
pub use session::Session;
use teardown::Resources;
use wait::Range;
use wait::{Released, Waiting};

use crate::{
    Identity, ProbeFault, Register, Removed, Update, error,
    reactor::{cq, register, sq},
};

pub mod wait;

mod outcome;

pub mod enter;

pub(crate) mod ffi;
mod map;

type Checked<T> = Outcome<T, Identity<T>>;
type Active<T, S, F> = Waiting<Session<T, S, F>, T>;
type Phase<S, T> = probe::State<S, Waiting<S, T>>;
type Stage<T, S, F> = Phase<Session<T, S, F>, T>;
type Interrupted<S, T> = Stopped<Phase<S, T>, ProbeFault<T>>;
type Stored<'p, T, L, P> = Result<P, Occupied<'p, Resources<T, L, P>>>;
type SetupSlot<T, L, P> = engine::raw::Recovery<Resources<T, L, P>, Released<T, L, Removed<T>>>;
type SetupError<'p, T, L, P, F> =
    engine::Rejected<F, Occupied<'p, Resources<T, L, P>>, Occupied<'p, Released<T, L, Removed<T>>>>;

impl<T: Codec> Ring<T> {
    pub(crate) fn accept<'p, L, P, F>(
        mut self,
        range: Range,
        recovery: &'p mut SetupSlot<T, L, P>,
    ) -> Result<Self, SetupError<'p, T, L, P, F>>
    where
        T::Context: probe::Context,
        L: memory::raw::Canary,
        P: Copy
            + From<ProbeFault<T>>
            + From<probe::Syscall<Identity<T>, probe::Creation>>
            + From<probe::Syscall<Identity<T>, dope_sys::Errno>>
            + From<probe::Syscall<Identity<T>, Update>>
            + From<accept::Check<Identity<T>>>,
        F: From<P> + From<(Removed<T>, sq::Fixed)>,
    {
        use std::os::fd::AsFd as _;

        use complete::flags::Flow;
        use dope_sys::{Errno, engine::Rejected, io::fd::Fd};
        use probe::Context as _;

        use crate::{Backend, reactor::op::sockets, sockets::probe::Loopback};
        use wait::{Accepted, Listener};

        let probe = T::Context::LISTENER;
        let link = match Loopback::new() {
            Ok(link) => link,
            Err(error) => {
                return Err(Rejected::from(Resources::close_ring(
                    self,
                    probe::Syscall { probe, error }.into(),
                    recovery.cleanup_slot(),
                )));
            }
        };
        let file = match self.registry().occupy(range.fixed(), link.as_fd()) {
            Ok(file) => file,
            Err(error) => {
                return Err(Rejected::from(Resources::close_ring(
                    self,
                    probe::Syscall { probe, error }.into(),
                    recovery.cleanup_slot(),
                )));
            }
        };
        let mut state = Listener {
            ring: self,
            link,
            range,
            file,
        };
        if let Err(cause) = state.direct::<P>() {
            return Err(Rejected::from(state.fail(cause, recovery.cleanup_slot())));
        }
        let probe = T::Context::MULTISHOT;
        let client = match state.link.connect() {
            Ok(client) => client,
            Err(error) => {
                return Err(Rejected::from(state.fail(
                    probe::Syscall { probe, error }.into(),
                    recovery.cleanup_slot(),
                )));
            }
        };
        let entry = sockets::accept::<true, true>(state.range.fixed()).user_data(T::probe(probe));
        let (active, done) = match Accepted::submit(&mut state.ring, &entry, probe) {
            Ok(done) => done,
            Err(cause) => {
                return Err(Rejected::from(
                    state.fail(cause.into(), recovery.cleanup_slot()),
                ));
            }
        };
        if let Err(error) = <Backend as Fd>::close::<Errno>(client) {
            return Err(Rejected::from(state.fail(
                probe::Syscall { probe, error }.into(),
                recovery.cleanup_slot(),
            )));
        }
        let flow = done.meta().flow();
        let result = match done.success() {
            Ok(result) => result,
            Err(error) => {
                return Err(Rejected::from(state.fail(
                    ProbeFault::<T>::Check(error).into(),
                    recovery.cleanup_slot(),
                )));
            }
        };
        if flow == Flow::Last {
            return Err(Rejected::from(
                state.fail(accept::Check::Early(probe).into(), recovery.cleanup_slot()),
            ));
        }
        let slot = match state.range.accepted(result) {
            Ok(slot) => slot,
            Err(cause) => {
                return Err(Rejected::from(state.fail(
                    accept::Check::Outside { probe, cause }.into(),
                    recovery.cleanup_slot(),
                )));
            }
        };
        if let Err(cause) = active.cancel() {
            return Err(Rejected::from(
                state.fail(cause.into(), recovery.cleanup_slot()),
            ));
        }
        if let Err(cause) = state.close(slot, T::Context::MULTI_CLOSE) {
            return Err(Rejected::from(
                state.fail(cause.into(), recovery.cleanup_slot()),
            ));
        }
        let removed = match state.ring.registry().try_remove(state.file) {
            Ok(()) => return Ok(state.ring),
            Err(removed) => removed,
        };
        let primary = probe::Removed::Release(probe::Syscall {
            probe: T::Context::RELEASE,
            error: removed.failure,
        });
        Err(match Released::raw(state.ring, removed.file, primary) {
            Ok(refused) => Rejected::Refused(refused.into()),
            Err(retained) => recovery.release(retained),
        })
    }

    pub(crate) fn empty(&mut self, probe: Identity<T>) -> Result<(), ProbeFault<T>> {
        let submit = {
            let mut queue = self.sq();
            queue.refresh();
            queue.len()
        };
        let complete: bounded::raw::U32<0, { u32::MAX }> = {
            let mut queue = self.completion();
            queue.acquire();
            queue.len()
        };
        if submit.get() != 0 || complete.get() != 0 {
            return Err(ProbeFault::<T>::Residual {
                probe,
                submit,
                complete,
            });
        }
        Ok(())
    }
}

type Error = create::Error<kernel::Errno<error::Setup>, kernel::Errno<error::Map>, Cleanup>;

#[derive(Debug)]
pub struct Ring<T> {
    pub(crate) fd: ffi::Fd,
    mapped: map::Mapped,
    features: u32,
    local: Invariant<T>,
}

/// Terminal ring storage and its registration authority, when held.
pub(crate) struct Release<T, A = register::Authority> {
    fd: ffi::Fd,
    maps: ffi::Map,
    auth: A,
    local: Invariant<T>,
}

impl<T> Ring<T> {
    pub fn completion(&mut self) -> cq::Queue<'_, T> {
        cq::Queue::new(&mut self.mapped.completion)
    }

    pub(in crate::reactor) fn into_release<A>(self, auth: A) -> Release<T, A> {
        Release {
            fd: self.fd,
            maps: self.mapped.maps,
            auth,
            local: self.local,
        }
    }

    /// Publishes the current SQ tail, refreshes the kernel-consumed head, and
    /// returns a one-shot snapshot for exactly one enter operation.
    pub(crate) fn enter_for<'a>(&'a mut self, auth: &'a register::Authority) -> Enter<'a, T> {
        Enter::new(&mut self.mapped.sq, ffi::Binding::registered(auth))
    }
}

impl<T: complete::raw::Token> create::Create for Ring<T> {
    type Setup = kernel::Errno<error::Setup>;
    type Map = kernel::Errno<error::Map>;
    type Unmap = kernel::Errno<error::Unmap>;
    type Cleanup = Cleanup;

    fn new<const MIN: u32, const MAX: u32, const CQ: u32>(
        submit: bounded::raw::U32<MIN, MAX>,
        complete: bounded::raw::U32<1, CQ>,
        defer: bool,
    ) -> Result<Self, Error> {
        const { assert!(MIN != 0) };
        let submit = num::NonZero::<u32>::MIN.saturating_add(submit.get() - 1);
        let complete = num::NonZero::<u32>::MIN.saturating_add(complete.get() - 1);
        ffi::Map::open(submit, complete, defer)
    }
}

impl<T> Ring<T> {
    pub fn prepare<const FILES: u32, const RANGE: u32>(
        &mut self,
        files: bounded::raw::U32<1, FILES>,
        range: Option<bounded::raw::U32<1, RANGE>>,
    ) -> Result<(), crate::Admission> {
        use prepare::{Feature, Rejection};

        if self.features & ffi::FEATURE_EXT_ARG == 0 {
            return Err(Rejection::Feature(Feature::ExtendedArguments));
        }
        if self.features & ffi::FEATURE_NODROP == 0 {
            return Err(Rejection::Feature(Feature::NoDrop));
        }
        if self.features & ffi::FEATURE_CQE_SKIP == 0 {
            return Err(Rejection::Feature(Feature::SkipCompletionOnSuccess));
        }
        let mut registry = self.registry();
        registry.cancel_all().map_err(Rejection::Cancel)?;
        registry.sparse_files(files).map_err(Rejection::Files)?;
        if let Some(range) = range {
            let len = range.abs_diff(bounded::raw::U32::exact::<1>());
            registry.file_range(len).map_err(Rejection::Range)?;
        }
        Ok(())
    }

    pub fn inspect(&mut self) -> Result<(), crate::Unsupported> {
        use inspect::Unsupported;

        use crate::reactor::op::{buffers, controls, files, messages, sockets};

        let probe =
            register::Probe::acquire(&mut self.registry()).map_err(Unsupported::Register)?;
        for required in &[
            controls::POLL,
            messages::SEND,
            messages::RECEIVE,
            sockets::ACCEPT,
            controls::CANCEL,
            sockets::CONNECT,
            files::CLOSE,
            files::METADATA,
            files::READ,
            files::WRITE,
            files::SYNC,
            buffers::SEND,
            buffers::RECEIVE,
            files::OPEN,
            files::RENAME,
            files::UNLINK,
            sockets::SHUTDOWN,
            sockets::CREATE,
            sockets::OPTION,
        ] {
            probe.require(*required).map_err(Unsupported::Opcode)?;
        }
        Ok(())
    }
}

impl<T> io::Close for Ring<T> {
    type State = Closing<T>;

    fn try_close(self) -> Result<(), Self::State> {
        io::Close::try_close(self.into_release(()))
    }
}

impl<T> io::Close for Release<T, ()> {
    type State = Closing<T>;

    fn try_close(self) -> Result<(), Self::State> {
        Closing::close(self.fd, self.maps, self.local)
    }
}

impl<T> io::Close for Release<T> {
    type State = owned::Retained<T>;

    fn try_close(self) -> Result<(), Self::State> {
        match self.fd.try_release(&self.auth) {
            Ok(()) => {
                Closing::close(self.fd, self.maps, self.local).map_err(owned::Retained::mapping)
            }
            Err(error) => Err(owned::Retained::registered(self, error)),
        }
    }
}

impl<T> Ring<T> {
    pub fn sq(&mut self) -> sq::raw::Queue<'_, T>
    where
        T: complete::raw::Token,
    {
        sq::raw::Queue::new(&mut self.mapped.sq)
    }
    pub fn enter(&mut self) -> Enter<'_, T> {
        Enter::new(&mut self.mapped.sq, self.fd.target())
    }
    pub fn registry(&mut self) -> Register<'_, T> {
        Register::new(&self.fd)
    }
    pub fn try_register<'p>(
        self,
        failed: slot::Vacant<'p, register::Attempt<T>>,
    ) -> Result<owned::Registered<T>, Occupied<'p, register::Attempt<T>>> {
        let auth = match register::Authority::register(&self.fd) {
            Ok(auth) => auth,
            Err(error) => return Err(failed.insert(register::Attempt::new(self, error))),
        };
        Ok(owned::Registered::new(self, auth))
    }
}

mod session;
pub mod teardown;

mod ready;

const _: () = {
    assert!(mem::size_of::<Release<()>>() == 5 * mem::size_of::<usize>());
    assert!(mem::align_of::<Release<()>>() == mem::align_of::<usize>());
};
