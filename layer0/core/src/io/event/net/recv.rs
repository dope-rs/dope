use std::{mem, ops::ControlFlow, task::Poll};

use dope_sys::table::permit::Queue as _;

use crate::{
    driver::{self, receive, route, route::kind},
    io,
    io::{
        event,
        event::{
            batch::{Flow, Item},
            entry::Entry,
        },
        recv,
    },
};

pub enum Outcome<'d> {
    Data(recv::Lease<'d>),
    Eof,
    Cancelled,
    Exhausted(receive::Exhausted<'d>),
    Starved(Retryable),
    Failed(crate::Errno),
}

#[repr(transparent)]
pub struct Completion<'d, S: route::Selection = route::Route, T = Outcome<'d>>(
    Entry<'d, kind::Recv, Item<T>, S>,
);

pub type Data<'d, S = route::Route> = Completion<'d, S, recv::Lease<'d>>;
pub enum Control<'d, S: route::Selection = route::Route> {
    Eof(Completion<'d, S, ()>),
    Cancelled(Completion<'d, S, ()>),
    Exhausted(Completion<'d, S, receive::Exhausted<'d>>),
    Starved(Completion<'d, S, Retryable>),
    Failed(Completion<'d, S, crate::Errno>),
}

pub enum Kind<'d, S: route::Selection = route::Route> {
    Data(Data<'d, S>),
    Control(Control<'d, S>),
}

/// The exact native error proving that a receive operation can retry.
///
/// Arbitrary errors cannot enter a retryable completion:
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
    ) -> Self {
        let outcome = match outcome {
            Ok(()) => Outcome::Eof,
            Err(errno) if errno == crate::Errno::NO_BUFFER_SPACE => {
                if flow == Flow::Last && crate::Permits::try_acquire().is_ok() {
                    Outcome::Exhausted(receive::Exhausted::from_driver(driver))
                } else {
                    Outcome::Starved(Retryable(errno))
                }
            }
            Err(errno) if errno == crate::Errno::CANCELED => Outcome::Cancelled,
            Err(errno) if errno.is_intr() || errno.is_block() => Outcome::Starved(Retryable(errno)),
            Err(errno) => Outcome::Failed(errno),
        };
        Self::new(target, flow, outcome)
    }
}

impl<'d, S: route::Selection, T> Completion<'d, S, T> {
    pub(in crate::io) const fn new(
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

    pub fn into_parts(self) -> (route::Erased<'d, kind::Recv, S>, Flow, T) {
        let (target, batch) = self.0.split();
        let (flow, outcome) = batch.into_parts();
        (target, flow, outcome)
    }

    pub fn erase_route(self) -> Completion<'d, route::Route, T> {
        Completion(self.0.erase_route())
    }
}

impl<'d, S: route::Selection> Completion<'d, S> {
    pub(in crate::io::event) fn in_scope<N: route::Selection>(self, scope: N) -> Completion<'d, N> {
        Completion(self.0.in_scope(scope))
    }

    /// Transfers the entire undelivered completion to driver reclamation.
    pub fn retire(self) -> io::Event<'d> {
        io::Event(event::Kind::RetiredRecv(self.erase_route()))
    }

    /// Retains the exact completion when its outcome cannot be delivered.
    pub fn dispatch<T>(
        self,
        dispatch: impl FnOnce(
            route::Erased<'d, kind::Recv, S>,
            Flow,
            Outcome<'d>,
        ) -> ControlFlow<Outcome<'d>, T>,
    ) -> ControlFlow<Self, T> {
        let (target, flow, outcome) = self.into_parts();
        dispatch(target, flow, outcome).map_break(|outcome| Self::new(target, flow, outcome))
    }

    pub fn classify(self) -> Kind<'d, S> {
        let (target, flow, outcome) = self.into_parts();
        match outcome {
            Outcome::Data(lease) => Kind::Data(Data::new(target, flow, lease)),
            Outcome::Eof => Kind::Control(Control::Eof(Completion::new(target, flow, ()))),
            Outcome::Cancelled => Kind::Control(Control::Cancelled(Completion::new(target, flow, ()))),
            Outcome::Exhausted(state) => {
                Kind::Control(Control::Exhausted(Completion::new(target, flow, state)))
            }
            Outcome::Starved(errno) => {
                Kind::Control(Control::Starved(Completion::new(target, flow, errno)))
            }
            Outcome::Failed(errno) => {
                Kind::Control(Control::Failed(Completion::new(target, flow, errno)))
            }
        }
    }
}

impl<'d, S: route::Selection> Data<'d, S> {
    pub fn rejoin(self) -> Completion<'d, S> {
        let (target, flow, lease) = self.into_parts();
        Completion::new(target, flow, Outcome::Data(lease))
    }
}

impl<'d, S: route::Selection> Control<'d, S> {
    pub const fn token(&self) -> route::Erased<'d, kind::Recv, S> {
        match self {
            Self::Eof(done) | Self::Cancelled(done) => done.token(),
            Self::Exhausted(done) => done.token(),
            Self::Starved(done) => done.token(),
            Self::Failed(done) => done.token(),
        }
    }

    pub const fn flow(&self) -> Flow {
        match self {
            Self::Eof(done) | Self::Cancelled(done) => done.flow(),
            Self::Exhausted(done) => done.flow(),
            Self::Starved(done) => done.flow(),
            Self::Failed(done) => done.flow(),
        }
    }

    pub fn erase_route(self) -> Control<'d> {
        match self {
            Self::Eof(done) => Control::Eof(done.erase_route()),
            Self::Cancelled(done) => Control::Cancelled(done.erase_route()),
            Self::Exhausted(done) => Control::Exhausted(done.erase_route()),
            Self::Starved(done) => Control::Starved(done.erase_route()),
            Self::Failed(done) => Control::Failed(done.erase_route()),
        }
    }

    pub fn rejoin(self) -> Completion<'d, S> {
        match self {
            Self::Eof(done) => {
                let (target, flow, ()) = done.into_parts();
                Completion::new(target, flow, Outcome::Eof)
            }
            Self::Cancelled(done) => {
                let (target, flow, ()) = done.into_parts();
                Completion::new(target, flow, Outcome::Cancelled)
            }
            Self::Exhausted(done) => done.rejoin(),
            Self::Starved(done) => {
                let (target, flow, error) = done.into_parts();
                Completion::new(target, flow, Outcome::Starved(error))
            }
            Self::Failed(done) => {
                let (target, flow, error) = done.into_parts();
                Completion::new(target, flow, Outcome::Failed(error))
            }
        }
    }
}

impl<'d, S: route::Selection> Completion<'d, S, receive::Exhausted<'d>> {
    pub fn register(
        self,
        registration: receive::Registration<'d>,
    ) -> Result<Poll<receive::Attempt<'d>>, (Self, receive::Stale)> {
        let (target, flow, proof) = self.into_parts();
        match registration.exhausted(proof) {
            Ok(attempt) => Ok(attempt),
            Err((proof, stale)) => Err((Self::new(target, flow, proof), stale)),
        }
    }

    pub fn rejoin(self) -> Completion<'d, S> {
        let (target, flow, proof) = self.into_parts();
        Completion::new(target, flow, Outcome::Exhausted(proof))
    }
}

impl<'d, S: route::Selection> From<Completion<'d, S>> for io::Event<'d> {
    fn from(done: Completion<'d, S>) -> Self {
        Self(event::Kind::Recv(done.erase_route()))
    }
}

const _: () = {
    assert!(mem::size_of::<Retryable>() == mem::size_of::<crate::Errno>());
    assert!(mem::align_of::<Retryable>() == mem::align_of::<crate::Errno>());
    assert!(mem::size_of::<Option<Retryable>>() == mem::size_of::<Option<crate::Errno>>());
    assert!(mem::size_of::<[Retryable; 4]>() == mem::size_of::<[crate::Errno; 4]>());
    assert!(
        mem::size_of::<Completion<'static>>()
            == mem::size_of::<(route::Erased<'static, kind::Recv>, Flow, Outcome<'static>)>()
    );
    assert!(
        mem::align_of::<Completion<'static>>()
            == mem::align_of::<(route::Erased<'static, kind::Recv>, Flow, Outcome<'static>)>()
    );
    assert!(
        mem::size_of::<Data<'static>>()
            == mem::size_of::<(
                route::Erased<'static, kind::Recv>,
                Flow,
                recv::Lease<'static>,
            )>()
    );
    assert!(
        mem::align_of::<Data<'static>>()
            == mem::align_of::<(
                route::Erased<'static, kind::Recv>,
                Flow,
                recv::Lease<'static>,
            )>()
    );
    assert!(mem::size_of::<Control<'static>>() <= mem::size_of::<Completion<'static>>());
    assert!(mem::align_of::<Control<'static>>() <= mem::align_of::<Completion<'static>>());
    assert!(mem::size_of::<Kind<'static>>() <= mem::size_of::<Completion<'static>>());
};
