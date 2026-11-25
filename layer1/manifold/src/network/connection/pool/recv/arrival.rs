use dope_core::{driver::route, io::event::{batch::Flow, net::recv}};

use crate::network::connection::event;

mod phase {
    use super::Flow;

    pub enum Timing<R = ()> {
        Fresh(Flow),
        Replay(R),
    }

    pub struct Receipt<R>(pub(super) R);

    impl<R> From<Flow> for Timing<R> {
        fn from(flow: Flow) -> Self {
            Self::Fresh(flow)
        }
    }

    impl<R> From<Receipt<R>> for Timing<R> {
        fn from(receipt: Receipt<R>) -> Self {
            Self::Replay(receipt.0)
        }
    }
}

pub(crate) use phase::Timing;

/// A completion retaining whether its kernel flight still needs observation.
/// Only receive dispatch can separate the payload from that authority.
#[must_use = "receive input must be delivered, deferred, or dropped"]
pub struct Input<T, P> {
    pub(crate) value: T,
    pub(crate) phase: P,
}

pub type QueuedControl<'d> = Input<recv::Control<'d>, phase::Receipt<()>>;

impl<'d> QueuedControl<'d> {
    pub(crate) fn new(value: recv::Control<'d>) -> Self {
        Self {
            value,
            phase: phase::Receipt(()),
        }
    }

    pub const fn value(&self) -> &recv::Control<'d> {
        &self.value
    }

    pub(crate) fn into_inner(self) -> recv::Control<'d> {
        self.value
    }
}

pub struct Bound<E, A> {
    pub(crate) entry: E,
    pub(crate) item: A,
}

impl<E, A> Bound<E, A> {
    pub fn detach(self) -> A {
        self.item
    }
}

impl<'owner, 'ctx, S, C, R>
    Bound<(&'owner mut S, &'ctx mut C), (R, bool)>
{
    pub fn into_parts(self) -> ((&'owner mut S, &'ctx mut C), (R, bool)) {
        (self.entry, self.item)
    }
}

impl<E, D, C> Bound<E, event::Kind<D, C>> {
    pub fn classify(self) -> event::Kind<Bound<E, D>, Bound<E, C>> {
        match self.item {
            event::Kind::Data(item) => event::Kind::Data(Bound { entry: self.entry, item }),
            event::Kind::Control(item) => event::Kind::Control(Bound { entry: self.entry, item }),
        }
    }
}

pub trait Arrival<'d, R = ()> {
    type Observed;
    type Phase: Into<Timing<R>>;

    fn observe(self) -> Input<Self::Observed, Self::Phase>;
}

impl<'d, T, R, P: Into<Timing<R>>> Arrival<'d, R> for Input<T, P> {
    type Observed = T;
    type Phase = P;

    fn observe(self) -> Self {
        self
    }
}

impl<'d, R, K: route::Selection> Arrival<'d, R> for recv::Data<'d, K> {
    type Observed = event::Data<'d, (), K>;
    type Phase = Flow;

    fn observe(self) -> Input<Self::Observed, Flow> {
        let (token, more, lease) = self.into_parts();
        Input {
            value: event::Data::new(token, lease),
            phase: more,
        }
    }
}

impl<'d, R, K: route::Selection> Arrival<'d, R> for event::Data<'d, R, K> {
    type Observed = event::Data<'d, (), K>;
    type Phase = phase::Receipt<R>;

    fn observe(self) -> Input<Self::Observed, Self::Phase> {
        let (value, receipt) = self.into_parts();
        Input {
            value,
            phase: phase::Receipt(receipt),
        }
    }
}

impl<'d, K: route::Selection> Arrival<'d> for recv::Control<'d, K> {
    type Observed = Self;
    type Phase = Flow;

    fn observe(self) -> Input<Self::Observed, Flow> {
        Input {
            phase: self.flow(),
            value: self,
        }
    }
}
