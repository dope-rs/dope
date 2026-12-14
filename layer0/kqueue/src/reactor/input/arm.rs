use std::marker::PhantomData;

use crate::{
    reactor::{
        read::{self, Family},
        ready::acquire,
        watch::Poll,
    },
    table::change,
};
use dope_sys::{
    Errno,
    io::{reactor::ready, socket::accept},
};

use crate::{
    reactor::input::{Kind, Request, sealed::registry::Reads},
    ring::event::registration,
    store::{done::Vacancy, record::Row, table::Files},
};

pub struct Arm<'a, C: read::Context, E, F> {
    files: &'a mut Files<C::Slots>,
    reads: &'a mut Reads<C>,
    poll: &'a mut Poll<C::Slots, F>,
    event: PhantomData<fn() -> E>,
}

impl<'a, C, E, F> Arm<'a, C, E, F>
where
    C: read::Context,
    E: read::Complete<Key = C::Key, Flow = C::Flow>,
    F: ready::Failure<
            Operation = (),
            Index = <C::Slots as change::Slots>::Index,
            Missing = <C::Slots as crate::table::Slots>::Missing,
        >,
{
    pub fn new(
        files: &'a mut Files<C::Slots>,
        reads: &'a mut Reads<C>,
        poll: &'a mut Poll<C::Slots, F>,
    ) -> Self {
        Self {
            files,
            reads,
            poll,
            event: PhantomData,
        }
    }

    pub fn accept_one(
        &mut self,
        key: C::Key,
        slot: <C::Slots as change::Slots>::Physical,
        addr: C::Peer,
        vacant: Vacancy<'_, E>,
    ) {
        self.start(slot, key, Kind::Accept((Some(addr), E::LAST)), vacant);
    }

    pub fn accept_many(
        &mut self,
        key: C::Key,
        slot: <C::Slots as change::Slots>::Physical,
        vacant: Vacancy<'_, E>,
    ) {
        self.start(slot, key, Kind::Accept((None, E::MORE)), vacant);
    }

    pub fn recv(
        &mut self,
        key: C::Key,
        slot: <C::Slots as change::Slots>::Physical,
        vacant: Vacancy<'_, E>,
    ) {
        self.start(slot, key, Kind::Recv, vacant);
    }

    pub fn message(
        &mut self,
        key: C::Key,
        slot: <C::Slots as change::Slots>::Physical,
        datagram: C::Datagram,
        vacant: Vacancy<'_, E>,
    ) {
        self.start(slot, key, Kind::Message(datagram), vacant);
    }

    fn start(
        &mut self,
        fixed: <C::Slots as change::Slots>::Physical,
        key: C::Key,
        kind: Request<C>,
        vacant: Vacancy<'_, E>,
    ) {
        let Some((_, file)) = acquire::<_, _, { libc::EVFILT_READ }>(self.files, self.poll, fixed)
        else {
            return;
        };
        let slot = Row::new(file.id(), key, kind);
        let vacancy = match self.reads.try_vacant(slot) {
            Ok(vacancy) => vacancy,
            Err((slot, cause)) => {
                match slot.family() {
                    Family::Accept => vacant.push(E::rejected(
                        slot.key,
                        accept::Error::Registration(cause),
                        E::LAST,
                    )),
                    Family::Recv => {
                        vacant.push(E::control(slot.key, Err(registration(cause)), E::LAST));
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
}

pub(super) fn fail<E: read::Complete>(key: E::Key, family: Family, errno: Errno) -> E {
    match family {
        Family::Accept => E::rejected(key, accept::Error::Syscall(errno), E::LAST),
        Family::Recv => E::control(key, Err(errno), E::LAST),
    }
}
