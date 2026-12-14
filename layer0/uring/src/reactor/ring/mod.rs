use crate::reactor::register::owned;
type Invariant<T> = marker::PhantomData<(ThreadBound, fn(T) -> T)>;

use std::{marker, mem, num};

use dope_sys::{
    engine, io,
    io::reactor::complete,
    kernel, probe,
    probe::accept,
    ring::{create, prepare, prepare::inspect},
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
use wait::{Range, Released};

use crate::{
    Probe, ProbeFault, Register, Removed, SetupError, Update, error,
    reactor::{cq, register, sq},
};

pub mod wait;

mod outcome;

pub mod enter;

pub(crate) mod ffi;
mod map;

type Checked<T> = Outcome<T, Probe>;
type Stage<T, S, F> = (Session<T, S, F>, probe::State<(), Probe>);
type Stored<'p, T, P> = Result<P, Occupied<'p, Resources<T, P>>>;
type SetupSlot<T, P, Q> = engine::Recovery<Resources<T, P>, Released<T, Removed>, Q>;

type Probed<'p, T, P, Q, S> = Result<(S, &'p mut SetupSlot<T, P, Q>), SetupError<'p, T, P>>;

impl<T: complete::Token> Ring<T> {
    pub(crate) fn accept<'p, P, Q>(
        mut self,
        range: Range,
        recovery: &'p mut SetupSlot<T, P, Q>,
    ) -> Probed<'p, T, P, Q, Self>
    where
        P: Copy
            + From<ProbeFault<T>>
            + From<probe::Syscall<Probe, probe::Creation>>
            + From<probe::Syscall<Probe, dope_sys::Errno>>
            + From<probe::Syscall<Probe, Update>>
            + From<accept::Check<Probe>>,
    {
        use std::os::fd::AsFd as _;

        use crate::{reactor::Held, sockets::probe::Loopback};
        use dope_sys::{engine::Rejected, io::Close as _};
        use wait::{Listener, recovery::Recovery};

        let probe = Probe::RegisterAcceptListener;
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
        if let Err(cause) = state.verify::<P>() {
            let held = Held::new(state.ring.into_release(()), state.file);
            return Err(Rejected::from(Recovery::file(
                held.try_close(),
                cause,
                recovery.cleanup_slot(),
            )));
        }
        let removed = match state.ring.registry().try_remove(state.file) {
            Ok(()) => return Ok((state.ring, recovery)),
            Err(removed) => removed,
        };
        let primary = probe::Removed::Release(probe::Syscall {
            probe: Probe::ReleaseAcceptListener,
            error: removed.failure,
        });
        let slot = removed.file.slot();
        let held = Held::new(state.ring.into_release(()), removed.file);
        Err(match held.try_close() {
            Ok(()) => Rejected::Removed((primary, slot)),
            Err(state) => recovery.release(Released::raw(state, primary)),
        })
    }

    pub(crate) fn empty(&mut self, probe: Probe) -> Result<(), ProbeFault<T>> {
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
}

impl<T: complete::Token> create::Create for Ring<T> {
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
    pub fn sq(&mut self) -> sq::Queue<'_, T>
    where
        T: complete::Token,
    {
        sq::Queue::new(&mut self.mapped.sq)
    }
    pub fn enter(&mut self) -> Enter<'_, T> {
        Enter::new(&mut self.mapped.sq, self.fd.target())
    }
    pub fn registry(&mut self) -> Register<'_> {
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
