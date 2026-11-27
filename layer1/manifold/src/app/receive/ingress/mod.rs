use std::{marker::PhantomData, ops::ControlFlow, pin};

use crate::network::wire::{self, receive::batch};
use dope_core::{
    driver::{
        self, route,
        route::Identity,
        schedule::{self, ready},
    },
    io::{
        self,
        event::{Member, net::recv},
    },
};
use schedule::app::batch::Reserved;

pub(crate) const IOV_CAP: usize = 32;

pub(crate) trait Ingress<'d, ID: Identity, M>: Sized {
    fn data<'event, K: route::Selection>(
        self: pin::Pin<&mut Self>,
        member: Member<'event, 'd, recv::Data<'d>, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> ControlFlow<io::event::Dispatch<'event, 'd, K>>;

    fn resume(
        self: pin::Pin<&mut Self>,
        target: route::Target<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    );
}

pub(crate) trait Admission<'turn, 'd: 'turn>: Sized {
    type Settled;

    fn empty(self) -> Self::Settled;

    fn reserve(
        work: schedule::app::Work<'turn, 'd>,
        charge_first: bool,
    ) -> schedule::Capacity<Self>;

    fn replay(
        first: bool,
        ready: ready::Key<'d>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> Option<Self> {
        match Self::reserve(turn.app(), !first) {
            schedule::Capacity::Available(work) => Some(work),
            schedule::Capacity::Exhausted => {
                driver.driver_ref().ready().activate(ready);
                None
            }
        }
    }
}

pub(crate) struct Single<'turn, 'd>(PhantomData<schedule::Turn<'turn, 'd>>);

impl<'turn, 'd: 'turn> Admission<'turn, 'd> for Single<'turn, 'd> {
    type Settled = ();

    fn empty(self) {}

    fn reserve(
        work: schedule::app::Work<'turn, 'd>,
        charge_first: bool,
    ) -> schedule::Capacity<Self> {
        if charge_first && work.permit().is_none() {
            schedule::Capacity::Exhausted
        } else {
            schedule::Capacity::Available(Self(PhantomData))
        }
    }
}

impl<'turn, 'd: 'turn, W: wire::Spec + 'd> Admission<'turn, 'd>
    for Reserved<'turn, 'd, batch::Capacity<'d, W>>
{
    type Settled = Reserved<'turn, 'd, ()>;

    fn empty(self) -> Self::Settled {
        Reserved::empty(self)
    }

    fn reserve(
        work: schedule::app::Work<'turn, 'd>,
        charge_first: bool,
    ) -> schedule::Capacity<Self> {
        let Some(slots) = work.remaining().checked_sub(usize::from(charge_first)) else {
            return schedule::Capacity::Exhausted;
        };
        let Some(capacity) = batch::Capacity::fit_spare(batch::Spare::from_usize(slots)) else {
            return schedule::Capacity::Exhausted;
        };
        Reserved::reserve(work, capacity, charge_first)
    }
}

const _: () = assert!(size_of::<Single<'static, 'static>>() == 0);
const _: () = assert!(
    size_of::<
        schedule::Capacity<Reserved<'static, 'static, batch::Capacity<'static, wire::Identity>>>,
    >() == size_of::<Option<Reserved<'static, 'static, batch::Capacity<'static, wire::Identity>>>>(
    )
);
