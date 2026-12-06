use std::{marker::PhantomData, ptr};

use dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{Entry, Item, kind},
};
use o3::mem::slot;

use crate::{
    Errno,
    driver::{
        retained::flight::Complete,
        route::{self, kind::Class},
    },
    io::{
        event::{Dispatch, Output, Received, net::Owned, sealed::Payload},
        transfer,
    },
};

#[repr(transparent)]
pub struct Member<'event, 'd, T, S: route::Selection = route::Route> {
    dispatch: Dispatch<'event, 'd, S>,
    value: PhantomData<fn() -> T>,
}

impl<'event, 'd, T, S: route::Selection> Member<'event, 'd, T, S> {
    pub(in crate::io::event) fn new(dispatch: Dispatch<'event, 'd, S>) -> Self {
        Self {
            dispatch,
            value: PhantomData,
        }
    }

    pub fn get(&self) -> &T {
        let event = ptr::from_ref::<Output<'d>>(&self.dispatch.event).cast::<Payload<T>>();
        // SAFETY: the private selector paired T with this initialized variant.
        unsafe { (*event).value.assume_init_ref() }
    }

    pub fn into_slot(self) -> slot::Occupied<'event, T> {
        let event = self.dispatch.event.into_uninit().get_mut().as_mut_ptr();
        // SAFETY: this selected slot transfers its only live payload destructor.
        unsafe { slot::raw::Vacant::new(&mut (*event.cast::<Payload<T>>()).value).assume_init() }
    }

    pub fn take(self) -> (T, slot::raw::Vacant<'event, Output<'d>>) {
        let mut vacant = self.dispatch.event.into_uninit();
        let event = vacant.get_mut().as_mut_ptr().cast::<Payload<T>>();
        // SAFETY: the selected value is live and its former owner is disarmed.
        (unsafe { (*event).value.assume_init_read() }, vacant)
    }

    pub fn route(&self) -> route::Route {
        self.dispatch.route.into_route()
    }

    pub fn into_event(self) -> slot::Occupied<'event, Output<'d>> {
        self.dispatch.into_event()
    }

    pub fn dispatch(self) -> Dispatch<'event, 'd, S> {
        self.dispatch
    }
}

impl<'d, S: route::Selection>
    Member<'_, 'd, Entry<Complete<'d>, kind::Send, Result<transfer::Len, Errno>>, S>
{
    pub fn take_routed(
        self,
    ) -> (
        route::Erased<'d, kind::Send, S>,
        Result<transfer::Len, Errno>,
    ) {
        let scope = self.dispatch.route;
        let (done, _) = self.take();
        let (target, result) = done.into_parts();
        (target.with_marker(scope), result)
    }
}

impl<'event, 'd, S: route::Selection>
    Member<'event, 'd, Entry<Complete<'d>, kind::Recv, Item<Received<'d>>>, S>
{
    pub fn consume(
        self,
    ) -> (
        route::Erased<'d, kind::Recv, S>,
        Flow,
        slot::Occupied<'event, Received<'d>>,
    ) {
        let scope = self.dispatch.route;
        let (target, flow, value) =
            Entry::<Complete<'d>, kind::Recv, Item<Received<'d>>>::consume(self.into_slot());
        (target.with_marker(scope), flow, value)
    }
}

impl<'d, ID: route::Identity> Member<'_, 'd, Owned<'d>, PhantomData<ID>> {
    pub fn operation(&self) -> route::Operation<'d, <ID as route::Materialize<kind::Send>>::With> {
        let owned = self.get();
        let target = owned.token();
        route::Operation::new(
            route::Token::from_flight(
                target.epoch(),
                target.slot(),
                <kind::Send as Class>::CODE,
                ID::ROUTE,
            ),
            route::Brand::new(owned.driver),
        )
    }
}
