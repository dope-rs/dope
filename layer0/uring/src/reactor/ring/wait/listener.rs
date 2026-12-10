use crate::reactor::register::owned;
use dope_sys::{
    Errno,
    io::{fd::Fd, reactor::submit::Control},
    memory, probe,
    probe::{Context as _, accept},
    table::token,
};
use o3::mem::slot;

use crate::{
    Backend, Identity, ProbeFault, Ring,
    reactor::{
        op::sockets,
        ring::{
            Stored,
            teardown::Resources,
            wait::{self, Range, recovery::Recover},
        },
        sq,
    },
    sockets::probe::Loopback,
};

pub(crate) struct Listener<T: token::Codec> {
    pub(in crate::reactor::ring) ring: Ring<T>,
    pub(in crate::reactor::ring) link: Loopback,
    pub(in crate::reactor::ring) range: Range,
    pub(in crate::reactor::ring) file: owned::Occupied,
}

impl<T: token::Codec> Listener<T>
where
    T::Context: probe::Context,
{
    pub(in crate::reactor::ring) fn direct<P>(&mut self) -> Result<(), P>
    where
        P: Copy
            + From<ProbeFault<T>>
            + From<probe::Syscall<Identity<T>, dope_sys::Errno>>
            + From<accept::Check<Identity<T>>>,
    {
        const {
            assert!(size_of::<Self>() == size_of::<(Ring<T>, Loopback, Range, owned::Occupied)>());
            assert!(
                align_of::<Self>() == align_of::<(Ring<T>, Loopback, Range, owned::Occupied)>()
            );
        }
        let probe = T::Context::ACCEPT;
        let client = self
            .link
            .connect()
            .map_err(|error| probe::Syscall { probe, error })?;
        let entry = sockets::accept::<true, false>(self.range.fixed()).user_data(T::probe(probe));
        let done = wait::run(&mut self.ring, &entry, probe)?;
        <Backend as Fd>::close::<Errno>(client).map_err(|error| probe::Syscall { probe, error })?;
        let result = done.success().map_err(ProbeFault::<T>::Check)?;
        let slot = self
            .range
            .accepted(result)
            .map_err(|cause| accept::Check::Outside { probe, cause })?;
        self.close(slot, T::Context::ACCEPT_CLOSE).map_err(P::from)
    }

    pub(in crate::reactor::ring) fn close(
        &mut self,
        slot: sq::Fixed,
        probe: Identity<T>,
    ) -> Result<(), ProbeFault<T>> {
        let entry = <Backend as Control>::close(slot, T::probe(probe));
        wait::run(&mut self.ring, &entry, probe)?
            .zero()
            .map_err(ProbeFault::<T>::Check)
    }

    pub(in crate::reactor::ring) fn fail<'p, L: memory::raw::Canary, P: Copy>(
        self,
        primary: P,
        slot: slot::raw::Vacant<'p, Resources<T, L, P>>,
    ) -> Stored<'p, T, L, P> {
        Recover::file(self.ring, primary, self.file, slot)
    }
}
