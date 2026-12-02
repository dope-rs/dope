use std::{ops::ControlFlow, pin};

use dope_core::{
    driver::{self, route, route::Identity, schedule},
    io::{
        self,
        event::{Member, net::recv},
    },
};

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
