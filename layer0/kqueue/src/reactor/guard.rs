use dope_sys::{
    Errno,
    engine::{Local, admit},
    io::{
        reactor::{complete, submit::Slot},
        socket::{Domain, Kind, Origin, Prepare as _},
    },
    table::Install,
};

use crate::{
    Backend,
    ring::{event::Event, queue::Vacancy},
};

impl<C, T> admit::Guard<C> for Vacancy<'_, T>
where
    C: admit::Context<Native = Backend, Key = T>,
    T: complete::Token,
{
    fn socket(self, slot: C::Outbound, domain: Domain, key: C::Key) {
        let index = slot.into();
        let (result, detail) = match Backend::open(domain, Kind::Stream) {
            Err(error) => {
                let errno = match error.origin() {
                    Origin::Socket(errno) => errno,
                    Origin::Setup(error) => error.fault,
                };
                (Err(errno), Local::Socket(index, Err(error)))
            }
            Ok(handle) => match self.state.files.install(Slot::from_le(index), handle) {
                Ok(()) => (Ok(()), Local::Socket(index, Ok(()))),
                Err(error) => {
                    let errno = match error {
                        Install::Index(_) => Errno::BAD_DESCRIPTOR,
                        Install::Occupied(_) => Errno::ALREADY_EXISTS,
                    };
                    (Err(errno), Local::Install(index, error))
                }
            },
        };
        self.vacant.push(Event::sync(key, result).with(detail));
    }

    fn accept_multi(self, listener: C::Target, key: C::Key) {
        self.state.read().accept_many(
            key.encode() as usize,
            Slot::from_le(listener.into()),
            self.vacant,
        );
    }

    fn recv(self, slot: C::Target, key: C::Key) {
        self.state.read().recv(
            key.encode() as usize,
            Slot::from_le(slot.into()),
            self.vacant,
        );
    }

    fn recv_msg(self, fd: &C::Datagram<'_>, key: C::Key) {
        let Some(ticket) = crate::sealed::Datagram::admit(&self.state.recv) else {
            self.vacant
                .push(Event::new(key, Err(Errno::INVALID_ARGUMENT)));
            return;
        };
        self.state.read().message(
            key.encode() as usize,
            Slot::from_le(C::Target::from(fd).into()),
            ticket,
            self.vacant,
        );
    }

    fn shutdown(self, slot: C::Target, key: C::Key) {
        self.state.write().shutdown(
            key.encode() as usize,
            Slot::from_le(slot.into()),
            self.vacant,
        );
    }
}
