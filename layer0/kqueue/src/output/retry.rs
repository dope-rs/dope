use std::{marker::PhantomData, ops::ControlFlow, os::fd};

use crate::{
    output::{ARM, Kind, Pending, Record, State},
    store::{change::Interest, table::Files},
};
use dope_sys::{
    Errno,
    io::reactor::{
        complete::Vacancy,
        ready::{self, Failure as _},
        retry::{self, State as _, Vacancy as _},
    },
    table::{
        Error,
        change::{self, Interest as _},
    },
};

pub struct Retry<'a, C: retry::Context, E, P> {
    pub(crate) files: &'a mut Files<C::Slots>,
    pub(crate) state: &'a mut State<Pending<C>>,
    pub(crate) poll: &'a mut P,
    pub(crate) event: PhantomData<fn() -> E>,
}

impl<C, E, P> Retry<'_, C, E, P>
where
    C: retry::Context,
    E: retry::Complete<C>,
    P: ready::Poll<
            C::Slots,
            Files = Files<C::Slots>,
            Failure: ready::Failure<Operation = C::Operation>,
        >,
{
    pub(crate) fn file<'a>(
        files: &'a mut Files<C::Slots>,
        poll: &mut P,
        slot: <C::Slots as change::raw::Slots>::Physical,
        op: C::Operation,
    ) -> ControlFlow<
        (),
        (
            fd::BorrowedFd<'a>,
            Interest<'a, C::Slots, { libc::EVFILT_WRITE }>,
        ),
    > {
        poll.execute(
            || files.output(slot),
            |error| match error {
                Error::Missing(cause) => P::Failure::missing(op, cause),
                Error::Index(error) => error.into(),
            },
        )
    }

    pub(crate) fn insert(
        state: &mut State<Pending<C>>,
        file: Interest<'_, C::Slots, { libc::EVFILT_WRITE }>,
        key: C::Key,
        kind: Kind<C>,
        errno: Errno,
        vacant: impl Vacancy<Event = E>,
    ) {
        let pending = Pending {
            target: key,
            record: Record {
                file: file.id(),
                kind,
            },
        };
        let vacancy = match state.vacancy(pending) {
            Ok(vacancy) => vacancy,
            Err(pending) => {
                vacant.push(pending.rejected(errno));
                return;
            }
        };
        file.arm(ARM, key.into());
        vacancy.commit();
    }
}
