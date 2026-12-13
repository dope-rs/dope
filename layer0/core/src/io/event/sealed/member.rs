use std::marker::PhantomData;

use dope_sys::io::reactor::{complete::flags::Flow, event::kind};
use o3::mem::slot;

use crate::{
    Errno,
    driver::route,
    io::{
        Received,
        event::{Data, Dispatch, Entry, Item, Kind, Recv, Stop, net::Owned},
        transfer,
    },
};

pub struct Member<'event, 'd, T, S: route::Selection = route::Route> {
    value: slot::Child<'event, Kind<'d>, u8, T>,
    route: S,
}

impl<'event, 'd, T, S: route::Selection> Member<'event, 'd, T, S> {
    pub(in crate::io::event) fn new(
        value: T,
        slot: slot::Vacant<'event, Kind<'d>>,
        route: S,
    ) -> Self {
        Self {
            value: slot.insert_after(value),
            route,
        }
    }

    pub fn get(&self) -> &T {
        self.value.get()
    }

    pub fn into_slot(self) -> slot::Occupied<'event, T> {
        self.value.into_slot()
    }

    pub fn take(self) -> (T, slot::Vacant<'event, Kind<'d>>) {
        self.value.take()
    }

    pub fn route(&self) -> route::Route {
        self.route.into_route()
    }

    pub fn dispatch(self) -> Dispatch<'event, 'd, S>
    where
        Kind<'d>: From<T>,
    {
        let (value, slot) = self.value.take();
        Dispatch {
            event: slot.insert(value.into()),
            route: self.route,
        }
    }
}

impl<'event, 'd, S: route::Selection> Member<'event, 'd, Recv<'d, Stop<false>>, S> {
    pub fn into_failed(self, error: Errno) -> Dispatch<'event, 'd, S> {
        let (done, slot) = self.value.take();
        let (target, flow, _) = done.into_batch();
        Dispatch {
            event: slot.insert(Kind::RecvFailed(Entry {
                target,
                value: Item::new(flow, error),
            })),
            route: self.route,
        }
    }
}

impl<'d, S: route::Selection>
    Member<'_, 'd, Entry<'d, kind::Send, Result<transfer::Len, Errno>>, S>
{
    pub fn take_routed(
        self,
    ) -> (
        route::Erased<'d, kind::Send, S>,
        Result<transfer::Len, Errno>,
    ) {
        let (done, _) = self.value.take();
        let (target, result) = done.into_parts();
        (target.with_marker(self.route), result)
    }
}

impl<'event, 'd, S: route::Selection> Member<'event, 'd, Data<'d>, S> {
    pub fn consume(
        self,
    ) -> (
        route::Erased<'d, kind::Recv, S>,
        Flow,
        slot::Occupied<'event, Received<'d>>,
    ) {
        let (target, flow, value) = Data::consume(self.value.into_slot());
        (target.with_marker(self.route), flow, value)
    }
}

impl<'event, 'd, S: route::Selection> Member<'event, 'd, Owned<'d>, S> {
    pub(crate) fn split(self) -> (Owned<'d>, slot::Vacant<'event, Kind<'d>>, S) {
        let (done, slot) = self.value.take();
        (done, slot, self.route)
    }

    pub(crate) fn restore(done: Owned<'d>, slot: slot::Vacant<'event, Kind<'d>>, route: S) -> Self {
        Self::new(done, slot, route)
    }
}

impl<'d, ID: route::Identity> Member<'_, 'd, Owned<'d>, PhantomData<ID>> {
    pub fn operation(&self) -> route::Operation<'d, <ID as route::Materialize<kind::Send>>::With> {
        let owned = self.get();
        let target = owned.completion.value();
        route::Operation::new(
            target.token::<kind::Send>(ID::ROUTE),
            route::Brand::new(owned.completion.driver),
        )
    }
}
