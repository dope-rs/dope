use std::{marker::PhantomData, ops::ControlFlow, ptr};

use dope_sys::{
    Errno,
    engine::admit,
    io::{
        reactor::{
            Full,
            complete::{self, Vacancy},
            read::{self, Call as _, Enabled, Family},
            ready::{self, Failure as _},
        },
        request,
        socket::{accept, addr},
    },
    table::{
        Error, Files as _,
        change::{self, Interest as _},
        registry::{self, Entry as _, Occupied as _, State as _, Vacancy as _},
    },
};

use crate::{
    reactor::input::{
        File, Slot,
        entry::{Id, Kind},
    },
    store::{registry::Registry, table::Files},
};

pub struct Arm<'a, C: read::Context, E, P> {
    pub(super) files: &'a mut Files<C::Slots>,
    pub(super) reads: &'a mut Registry<C>,
    pub(super) poll: &'a mut P,
    event: PhantomData<fn() -> E>,
}

impl<'a, C, E, P> read::Arm<'a, C, E, P> for Arm<'a, C, E, P>
where
    C: read::Context,
    E: read::Complete<Key = C::Key, Flow = C::Flow>,
    P: ready::Poll<
            C::Slots,
            Files = Files<C::Slots>,
            Failure: ready::Failure<Operation = C::Operation>,
        >,
{
    type Files = Files<C::Slots>;
    type Entry = Slot<C>;
    type Registry = Registry<C>;
    type Failure = P::Failure;

    fn new(files: &'a mut Self::Files, reads: &'a mut Self::Registry, poll: &'a mut P) -> Self {
        Self {
            files,
            reads,
            poll,
            event: PhantomData,
        }
    }

    fn accept_one(
        &mut self,
        key: C::Key,
        slot: <C::Slots as change::raw::Slots>::Physical,
        addr: &mut addr::Storage,
        vacant: impl Vacancy<Event = E>,
    ) {
        self.start(
            slot,
            Kind::Accept,
            |file| {
                <Slot<C> as read::raw::Entry<C>>::accept(
                    file,
                    key,
                    Some(ptr::NonNull::from(addr)),
                    E::LAST,
                )
            },
            vacant,
        );
    }

    fn accept_many(
        &mut self,
        key: C::Key,
        slot: <C::Slots as change::raw::Slots>::Physical,
        vacant: impl Vacancy<Event = E>,
    ) {
        self.start(
            slot,
            Kind::Accept,
            |file| <Slot<C> as read::raw::Entry<C>>::accept(file, key, None, E::MORE),
            vacant,
        );
    }

    fn recv(
        &mut self,
        key: C::Key,
        slot: <C::Slots as change::raw::Slots>::Physical,
        vacant: impl Vacancy<Event = E>,
    ) {
        self.start(
            slot,
            Kind::Recv,
            |file| <Slot<C> as read::raw::Entry<C>>::recv(file, key),
            vacant,
        );
    }

    fn message<I: request::Context>(
        &mut self,
        key: C::Key,
        fd: &I::Datagram<'_>,
        vacant: impl Vacancy<Event = E>,
    ) where
        C::Slots: change::raw::Slots<Physical = I::Target>,
    {
        self.start(
            <I::Target as From<&I::Datagram<'_>>>::from(fd),
            Kind::Message,
            |file| <Slot<C> as read::raw::Entry<C>>::message(file, key),
            vacant,
        );
    }

    fn try_cancel<F: From<Self::Failure>>(
        self,
        key: C::Key,
        family: Family,
        queue: &mut impl complete::Queue<Event = E>,
    ) -> Result<(), admit::Error<admit::Cause<F>>> {
        self.poll
            .check()
            .map_err(|cause| admit::Error::Rejected(admit::Cause::Reactor(cause.into())))?;
        let owner = self
            .reads
            .occupied(key, family)
            .ok_or(admit::Error::Rejected(admit::Cause::Absent(admit::Absent)))?;
        let interest = self
            .files
            .read(owner.get().file())
            .map_err(P::Failure::from)
            .map_err(|cause| admit::Error::Rejected(admit::Cause::Reactor(cause.into())))?;
        let vacant = queue.vacant().ok_or(admit::Error::Full(Full))?;
        if let Some(interest) = interest {
            interest.delete();
        }
        let call = owner.remove().operation();
        fail(call.key(), call.family(), Errno::CANCELED, vacant);
        Ok(())
    }

    fn enable(&mut self, file: File<C>, key: C::Key) -> Enabled {
        match self
            .poll
            .execute(|| self.files.read(file), P::Failure::from)
        {
            ControlFlow::Continue(Some(file)) => {
                file.arm(libc::EV_ENABLE | libc::EV_DISPATCH, key.into());
                Enabled::Ready
            }
            ControlFlow::Continue(None) => Enabled::Stale,
            ControlFlow::Break(()) => Enabled::Failed,
        }
    }

    fn finish(&mut self, id: Id) {
        if let Some(call) = self.reads.take(id) {
            self.delete(call.file());
        }
    }
}

impl<C, E, P> Arm<'_, C, E, P>
where
    C: read::Context,
    E: read::Complete<Key = C::Key, Flow = C::Flow>,
    P: ready::Poll<
            C::Slots,
            Files = Files<C::Slots>,
            Failure: ready::Failure<Operation = C::Operation>,
        >,
{
    fn start(
        &mut self,
        fixed: <C::Slots as change::raw::Slots>::Physical,
        kind: Kind,
        make: impl FnOnce(File<C>) -> Slot<C>,
        vacant: impl Vacancy<Event = E>,
    ) {
        let op = kind.operation::<C>();
        let file = match self.poll.execute(
            || self.files.try_read(fixed),
            |error| match error {
                Error::Missing(cause) => P::Failure::missing(op, cause),
                Error::Index(error) => error.into(),
            },
        ) {
            ControlFlow::Continue(file) => file,
            ControlFlow::Break(()) => return,
        };
        let slot = make(file.id());
        let vacancy = match self.reads.try_vacant(slot) {
            Ok(vacancy) => vacancy,
            Err((slot, cause)) => {
                let call = slot.operation();
                match call.family() {
                    Family::Accept => vacant.push(E::rejected(
                        call.key(),
                        accept::Error::Registration(cause),
                        E::LAST,
                    )),
                    Family::Recv => {
                        let errno = match cause {
                            registry::Failure::Slot => Errno::BAD_DESCRIPTOR,
                            registry::Failure::TargetOccupied | registry::Failure::FileOccupied => {
                                Errno::ALREADY_EXISTS
                            }
                            registry::Failure::TargetFull => Errno::TOO_MANY_FILES,
                        };
                        vacant.push(E::control(call.key(), Err(errno), E::LAST));
                    }
                }
                return;
            }
        };
        let echo = vacancy.insert();
        file.arm(
            libc::EV_ADD | libc::EV_ENABLE | libc::EV_DISPATCH,
            echo.into(),
        );
    }

    fn delete(&mut self, file: File<C>) {
        if let ControlFlow::Continue(Some(file)) = self
            .poll
            .execute(|| self.files.read(file), P::Failure::from)
        {
            file.delete();
        }
    }
}

pub(super) fn fail<E: read::Complete>(
    key: E::Key,
    family: Family,
    errno: Errno,
    vacant: impl Vacancy<Event = E>,
) {
    match family {
        Family::Accept => vacant.push(E::rejected(key, accept::Error::Syscall(errno), E::LAST)),
        Family::Recv => vacant.push(E::control(key, Err(errno), E::LAST)),
    }
}
