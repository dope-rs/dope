use std::ops::ControlFlow;

use dope_sys::{
    Errno,
    engine::admit,
    io::{
        reactor::complete,
        socket::option::{self, Source as _, Step as _},
    },
};

use crate::{
    Backend,
    ring::{Slot, event::Event, queue::Chain, sealed::Values},
};

impl<T: complete::Token, const N: usize> admit::Chain<T, N> for Chain<'_, T, N> {
    fn submit(issued: admit::Issued<Self, T, (&Values<N>, impl option::Cursor, Slot)>) {
        let (mut chain, token, (_, mut options, slot)) = issued.into_parts();
        let mut file = chain.state.files.borrow(slot).ok_or(Errno::BAD_DESCRIPTOR);
        while let Some(vacant) = chain.pending.vacant() {
            let result = file.and_then(|fd| {
                let step = options.pop();
                let (ControlFlow::Continue(kind) | ControlFlow::Break(kind)) = step.kind();
                Backend::set(fd, kind, step.value())
            });
            if result.is_err() {
                file = Err(Errno::CANCELED);
            }
            vacant.push(Event::sync(token, result));
        }
    }
}
