use std::{array, convert::Infallible};

use dope_sys::{
    engine::{admit, register},
    io::{
        reactor::{complete, submit::Poll as _},
        socket,
    },
};

use crate::{
    driver::poll::Poll,
    reactor::{op::sockets, sq},
};

impl<T: complete::Token> admit::Service<T> for sq::Vacancy<'_, T> {
    type Slot = sq::Fixed;
    type Reject = Infallible;

    fn cancel<const ALL: bool>(self, target: T, complete: T) -> Result<(), Self::Reject> {
        self.0.entry().cancel::<ALL, _>(target, complete);
        self.0.advance();
        Ok(())
    }

    fn arm(issued: admit::Issued<Self, T, register::Source<'_>>) -> Result<(), dope_sys::Errno> {
        let (vacancy, token, source) = issued.into_parts();
        vacancy.poll(&Poll::new(source, token));
        Ok(())
    }

    fn defer(issued: admit::Issued<Self, T, socket::Deferred<sq::Fixed>>) {
        let (vacancy, token, deferred) = issued.into_parts();
        let (slot, address, length) = deferred.parts();
        let mut entry = sq::Entry::new(sockets::CONNECT, sq::Descriptor::Fixed(slot));
        let fields = entry.fields();
        fields.command.address = address as u64;
        fields.command.offset = (length.get() as u64).to_ne_bytes();
        vacancy.push(entry, token);
    }

    fn peer<const N: usize>(issued: admit::Issued<Self, T, (sq::Fixed, &sq::Values<N>)>) {
        let (vacancy, token, (slot, output)) = issued.into_parts();
        let request = sockets::peer_uid(slot, output).user_data(token);
        vacancy.0.push(array::from_ref(&request));
    }
}
