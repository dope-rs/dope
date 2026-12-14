use crate::reactor::register::owned;
use dope_sys::{
    Errno,
    io::{
        fd::Fd,
        reactor::{
            complete::{self, flags::Flow},
            submit::{Control, Slot},
        },
    },
    probe,
    probe::accept,
};

use crate::{
    Backend, Probe, ProbeFault, Ring,
    reactor::{
        op::sockets,
        ring::{
            Checked,
            wait::{self, Range},
        },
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
    pub(in crate::reactor::ring) fn verify<P>(&mut self) -> Result<(), P>
    where
        P: From<ProbeFault<T>> + From<probe::Syscall<Probe, Errno>> + From<accept::Check<Probe>>,
    {
        const {
            assert!(size_of::<Self>() == size_of::<(Ring<T>, Loopback, Range, owned::Occupied)>());
            assert!(
                align_of::<Self>() == align_of::<(Ring<T>, Loopback, Range, owned::Occupied)>()
            );
        }
        self.check::<false, P>()?;
        self.check::<true, P>()
    }

    fn check<const MULTI: bool, P>(&mut self) -> Result<(), P>
    where
        P: From<ProbeFault<T>> + From<probe::Syscall<Probe, Errno>> + From<accept::Check<Probe>>,
    {
        let probe = Accepted::<T, MULTI>::PROBE;
        let client = self
            .link
            .connect()
            .map_err(|error| probe::Syscall { probe, error })?;
        let (active, done) = Accepted::<T, MULTI>::submit(&mut self.ring, self.file.slot())?;
        <Backend as Fd>::close::<Errno>(client).map_err(|error| probe::Syscall { probe, error })?;
        let result = done.success().map_err(ProbeFault::<T>::Check)?;
        if MULTI && done.meta().flow() == Flow::Last {
            return Err(accept::Check::Early(probe).into());
        }
        let slot = self
            .range
            .accepted(result)
            .map_err(|cause| accept::Check::Outside { probe, cause })?;
        active.finish(slot).map_err(P::from)
    }
}

#[must_use = "a live accept canary must reach its terminal completion"]
struct Accepted<'a, T, const MULTI: bool>(&'a mut Ring<T>);

impl<'a, T: complete::Token, const MULTI: bool> Accepted<'a, T, MULTI> {
    const PROBE: Probe = if MULTI {
        Probe::DirectAcceptMultishot
    } else {
        Probe::DirectAccept
    };

    fn submit(ring: &'a mut Ring<T>, listener: Slot) -> Result<(Self, Checked<T>), ProbeFault<T>> {
        let entry = sockets::accept::<MULTI>(listener).user_data(Self::PROBE.token::<T>());
        let done = wait::run(ring, &entry, Self::PROBE)?;
        Ok((Self(ring), done))
    }

    fn finish(self, slot: Slot) -> Result<(), ProbeFault<T>> {
        let probe = if MULTI {
            wait::cancel(self.0, Self::PROBE)?
                .canceled()
                .map_err(ProbeFault::<T>::Check)?;
            Probe::CloseDirectAcceptMultishot
        } else {
            Probe::CloseDirectAccept
        };
        let entry = <Backend as Control>::close(slot, probe.token::<T>());
        wait::run(self.0, &entry, probe)?
            .zero()
            .map_err(ProbeFault::<T>::Check)
    }
}
