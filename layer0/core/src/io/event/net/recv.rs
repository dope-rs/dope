use std::mem;

use dope_sys::table::permit::Queue as _;

use crate::{
    driver::{self, receive, route, route::kind},
    io,
    io::{
        event::{
            self,
            batch::{Flow, Item},
            entry::Entry,
        },
        recv,
    },
};

#[repr(transparent)]
pub struct Completion<'d, S: route::Selection = route::Route, T = ()>(
    Entry<'d, kind::Recv, Item<T>, S>,
);

pub type Data<'d, S = route::Route> = Completion<'d, S, recv::Lease<'d>>;

/// Exact native error proving that a receive operation can retry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Retryable(crate::Errno);

impl From<Retryable> for crate::Errno {
    fn from(error: Retryable) -> Self {
        error.0
    }
}

impl<'d> Completion<'d> {
    pub(crate) fn control(
        target: route::Erased<'d, kind::Recv>,
        outcome: Result<(), crate::Errno>,
        flow: Flow,
        driver: driver::Reference<'d>,
    ) -> io::Event<'d> {
        let kind = match outcome {
            Ok(()) => event::Kind::RecvEof(Self::new(target, flow, ())),
            Err(errno) if errno == crate::Errno::NO_BUFFER_SPACE => {
                if flow == Flow::Last && crate::Permits::try_acquire().is_ok() {
                    event::Kind::RecvExhausted(Completion::new(
                        target,
                        flow,
                        receive::Exhausted::from_driver(driver),
                    ))
                } else {
                    event::Kind::RecvStarved(Completion::new(target, flow, Retryable(errno)))
                }
            }
            Err(errno) if errno == crate::Errno::CANCELED => {
                event::Kind::RecvCancelled(Self::new(target, flow, ()))
            }
            Err(errno) if errno.is_intr() || errno.is_block() => {
                event::Kind::RecvStarved(Completion::new(target, flow, Retryable(errno)))
            }
            Err(errno) => event::Kind::RecvFailed(Completion::new(target, flow, errno)),
        };
        kind.into()
    }
}

impl<'d, S: route::Selection, T> Completion<'d, S, T> {
    pub(crate) const fn new(
        target: route::Erased<'d, kind::Recv, S>,
        flow: Flow,
        outcome: T,
    ) -> Self {
        Self(Entry::new(target, Item::new(flow, outcome)))
    }

    pub const fn token(&self) -> route::Erased<'d, kind::Recv, S> {
        self.0.token()
    }

    pub const fn flow(&self) -> Flow {
        self.0.value().flow()
    }

    pub const fn value(&self) -> &T {
        self.0.value().value()
    }

    pub fn value_mut(&mut self) -> &mut T {
        &mut self.0.value.value
    }

    pub fn into_parts(self) -> (route::Erased<'d, kind::Recv, S>, Flow, T) {
        let (target, batch) = self.0.split();
        let (flow, outcome) = batch.into_parts();
        (target, flow, outcome)
    }

    pub fn erase_route(self) -> Completion<'d, route::Route, T> {
        Completion(self.0.erase_route())
    }

    pub(in crate::io::event) fn in_scope<N: route::Selection>(
        self,
        scope: N,
    ) -> Completion<'d, N, T> {
        Completion(self.0.in_scope(scope))
    }
}

impl<'d, S: route::Selection> From<Data<'d, S>> for io::Event<'d> {
    fn from(done: Data<'d, S>) -> Self {
        Self(event::Kind::RecvData(done.erase_route()))
    }
}

const _: () = {
    assert!(mem::size_of::<Retryable>() == mem::size_of::<crate::Errno>());
    assert!(mem::align_of::<Retryable>() == mem::align_of::<crate::Errno>());
    assert!(
        mem::size_of::<Data<'static>>()
            == mem::size_of::<(
                route::Erased<'static, kind::Recv>,
                Flow,
                recv::Lease<'static>,
            )>()
    );
};
