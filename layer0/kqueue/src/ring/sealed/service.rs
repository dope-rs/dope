use std::mem;

use crate::{reactor::ready::Poll as _, table::Files as _};
use dope_sys::{
    Errno,
    engine::{admit, register},
    io::{
        reactor::{
            complete::{self, Vacancy as _},
            ready::Fault,
        },
        socket,
    },
    memory::buffer,
};

use crate::ring::{Slot, event::Event, queue::Vacancy, sealed::Values};

impl<T: complete::Token, L: buffer::Receive> admit::Service<T> for Vacancy<'_, T, L> {
    type Slot = Slot;
    type Reject = Fault;

    fn cancel<const ALL: bool>(self, target: T, complete: T) -> Result<(), Self::Reject> {
        let event = if self.state.cancel(target.encode() as usize)? {
            Event::new(target, Err(Errno::CANCELED))
        } else {
            Event::new(complete, Err(Errno::NOT_FOUND))
        };
        self.vacant.push(event);
        Ok(())
    }

    fn arm(issued: admit::Issued<Self, T, register::Source<'_>>) -> Result<(), Errno> {
        let (vacancy, token, source) = issued.into_parts();
        vacancy
            .state
            .poll
            .arm_shutdown(source, token.encode() as usize)?;
        vacancy.state.source = Some((token, source.interest));
        Ok(())
    }

    fn defer(issued: admit::Issued<Self, T, socket::Deferred<Slot>>) {
        let (vacancy, token, entry) = issued.into_parts();
        vacancy
            .state
            .write()
            .connect(token.encode() as usize, entry, vacancy.vacant);
    }

    fn peer<const N: usize>(issued: admit::Issued<Self, T, (Slot, &Values<N>)>) {
        const { assert!(N >= 3) };
        let (vacancy, token, (slot, output)) = issued.into_parts();
        let result = vacancy
            .state
            .files
            .borrow(slot)
            .ok_or(Errno::BAD_DESCRIPTOR)
            .and_then(crate::sealed::peer_uid)
            .map(|uid| {
                output[1].set(uid as libc::c_int);
                mem::size_of::<[libc::c_int; 3]>() as i32
            });
        vacancy.vacant.push(Event::new(token, result));
    }
}
