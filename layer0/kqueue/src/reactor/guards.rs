use dope_sys::{
    Errno,
    engine::admit,
    io::{
        reactor::{
            complete::Vacancy,
            read::Arm as _,
            ready::{
                self,
                delivery::entry::Create as _,
                store::{Exec, State as _, submit},
            },
            retry,
        },
        request,
        socket::{Domain, Kind, Prepare as _, option},
    },
};

use crate::{
    Kqueue,
    reactor::{Key, Slot},
    sockets::Handle,
};

/// Native state and its reserved completion cell, before host flight commitment.
pub struct Guard<'a, S, V> {
    pub(crate) state: &'a mut S,
    pub(crate) vacant: V,
}

impl<'a, S, V> Guard<'a, S, V> {
    pub(in crate::reactor) fn new(state: &'a mut S, vacant: V) -> Self {
        const {
            assert!(
                std::mem::size_of::<Self>()
                    == std::mem::size_of::<&mut S>() + std::mem::size_of::<V>()
            );
        }
        Self { state, vacant }
    }
}

impl<'a, C, V> admit::Guard<C> for Guard<'a, C::State, V>
where
    C: submit::Context<Handle = Handle> + admit::Context<Native = Kqueue, Key = Key<C>>,
    C::Context: 'a,
    V: Vacancy<Event = <C::Context as Exec>::Event>,
    C::Inputs: request::Context<Target = Slot<C>, Outbound = C::Outbound>,
{
    fn socket(self, slot: C::Outbound, domain: Domain, key: Key<C>) {
        self.vacant.push(C::Created::created(
            key,
            slot,
            Kqueue::open(domain, Kind::Stream),
        ));
    }

    fn accept_multi(self, listener: Slot<C>, key: Key<C>) {
        self.state.read().accept_many(key, listener, self.vacant);
    }

    fn recv(self, slot: Slot<C>, key: Key<C>) {
        self.state.read().recv(key, slot, self.vacant);
    }

    fn recv_msg(self, fd: &<C::Inputs as request::Context>::Datagram<'_>, key: Key<C>) {
        self.state.read().message::<C::Inputs>(key, fd, self.vacant);
    }

    fn shutdown(self, slot: Slot<C>, key: Key<C>) {
        retry::raw::Write::shutdown(&mut self.state.write(), key, slot, self.vacant);
    }
}

impl<C, V> admit::Options<C> for Guard<'_, C::State, V>
where
    C: ready::Driver + admit::Context<Native = Kqueue>,
    C::Inputs: request::Context<Target = Slot<C>>,
{
    fn set<O: option::Cursor>(&self, target: Slot<C>, options: Option<O>) -> Result<(), Errno> {
        self.state.set(target, options)
    }
}
