use crate::reactor::register::owned;
use dope_sys::{
    Errno,
    io::{
        fd::Fd,
        reactor::{complete, submit::Control},
    },
    memory::buffer,
    probe,
    probe::accept,
};
use o3::mem::slot;

use crate::{
    Backend, Probe, ProbeFault, Ring,
    reactor::{
        op::sockets,
        ring::{
            Stored,
            teardown::Resources,
            wait::{self, Range, recovery::Recovery},
        },
        sq,
    },
    sockets::probe::Loopback,
};

pub(crate) struct Listener<T: complete::Token> {
    pub(in crate::reactor::ring) ring: Ring<T>,
    pub(in crate::reactor::ring) link: Loopback,
    pub(in crate::reactor::ring) range: Range,
    pub(in crate::reactor::ring) file: owned::Occupied,
}

impl<T: complete::Token> Listener<T> {
    pub(in crate::reactor::ring) fn direct<P>(&mut self) -> Result<(), P>
    where
        P: Copy
            + From<ProbeFault<T>>
            + From<probe::Syscall<Probe, dope_sys::Errno>>
            + From<accept::Check<Probe>>,
    {
        const {
            assert!(size_of::<Self>() == size_of::<(Ring<T>, Loopback, Range, owned::Occupied)>());
            assert!(
                align_of::<Self>() == align_of::<(Ring<T>, Loopback, Range, owned::Occupied)>()
            );
        }
        let probe = Probe::DirectAccept;
        let client = self
            .link
            .connect()
            .map_err(|error| probe::Syscall { probe, error })?;
        let entry =
            sockets::accept::<true, false>(self.range.fixed()).user_data(probe.token::<T>());
        let done = wait::run(&mut self.ring, &entry, probe)?;
        <Backend as Fd>::close::<Errno>(client).map_err(|error| probe::Syscall { probe, error })?;
        let result = done.success().map_err(ProbeFault::<T>::Check)?;
        let slot = self
            .range
            .accepted(result)
            .map_err(|cause| accept::Check::Outside { probe, cause })?;
        self.close(slot, Probe::CloseDirectAccept).map_err(P::from)
    }

    pub(in crate::reactor::ring) fn close(
        &mut self,
        slot: sq::Fixed,
        probe: Probe,
    ) -> Result<(), ProbeFault<T>> {
        let entry = <Backend as Control>::close(slot, probe.token::<T>());
        wait::run(&mut self.ring, &entry, probe)?
            .zero()
            .map_err(ProbeFault::<T>::Check)
    }

    pub(in crate::reactor::ring) fn fail<'p, L: buffer::Canary, P: Copy>(
        self,
        primary: P,
        slot: slot::Vacant<'p, Resources<T, L, P>>,
    ) -> Stored<'p, T, L, P> {
        Recovery::file(self.ring, primary, self.file, slot)
    }
}
