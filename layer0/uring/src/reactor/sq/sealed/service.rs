use dope_sys::io::reactor::submit::Slot;
use std::convert::Infallible;

use dope_sys::{
    engine::{admit, register},
    io::{reactor::complete, socket},
};

use crate::reactor::{op::sockets, sq};

impl<T: complete::Token> admit::Service<T> for sq::Vacancy<'_, T> {
    type Reject = Infallible;

    fn cancel<const ALL: bool>(self, target: T, complete: T) -> Result<(), Self::Reject> {
        let mut slot = sq::State::edit(self);
        slot.get_mut().cancel::<ALL, _>(target, complete);
        slot.advance();
        Ok(())
    }

    fn arm(issued: admit::Issued<Self, T, register::Source<'_>>) -> Result<(), dope_sys::Errno> {
        let (vacancy, token, source) = issued.into_parts();
        vacancy.poll::<false>(source, token);
        Ok(())
    }

    fn defer(issued: admit::Issued<Self, T, socket::Deferred<Slot>>) {
        let (vacancy, token, deferred) = issued.into_parts();
        let (slot, address, length) = deferred.parts();
        let mut entry = sq::Entry::new(sockets::CONNECT, sq::Descriptor::Fixed(slot));
        let fields = entry.fields();
        fields.command.address = address as u64;
        fields.command.offset = (length.get() as u64).to_ne_bytes();
        vacancy.push(entry, token);
    }
}
