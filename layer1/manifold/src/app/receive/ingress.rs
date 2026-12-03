use dope_core::dope_sys::io::reactor::event::{Entry, Item, Report, kind};
use std::{ops::ControlFlow, pin};

use dope_core::{
    driver::{
        life,
        retained::flight,
        route::{self, Identity},
        schedule,
    },
    io::event::{Dispatch, Member},
};

pub(crate) const IOV_CAP: usize = 32;

pub(crate) trait Consumer<'d, ID: Identity, M>: Sized {
    fn data<'event, K: route::Selection>(
        self: pin::Pin<&mut Self>,
        member: Member<
            'event,
            'd,
            Entry<flight::Complete<'d>, kind::Recv, Item<crate::Received<'d>>>,
            K,
        >,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, K>>;

    fn resume(
        self: pin::Pin<&mut Self>,
        target: route::Target<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    );
}
