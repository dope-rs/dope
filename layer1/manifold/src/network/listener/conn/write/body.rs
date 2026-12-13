use crate::network::conn::{
    egress::{self, exec, reserve::exact},
    setup::Native as _,
};
use crate::network::listener::conn::{
    Ctx, Sent, Spec, Tagged,
    write::{self, sealed},
};
use dope_core::driver::{
    self,
    schedule::{app, ready},
};
use dope_net::link::egress::Geometry;
use o3::mem::{self, Lease, lease};

pub enum Error {
    Deferred(write::Deferred),
    Closed,
    Unavailable(exact::Failure),
    Rejected(egress::Reject),
}

pub struct Grant<'a, 'turn, 'w, 'd: 'w, X: Spec<'d>> {
    work: app::Work<'turn, 'd>,
    slot: Lease<sealed::Writer<'a, 'turn, 'w, 'd, X>, lease::Open>,
}

impl<'a, 'turn, 'w, 'd, X: Spec<'d>> Grant<'a, 'turn, 'w, 'd, X> {
    pub fn try_new(
        ctx: &'a mut Ctx<'turn, 'w, 'd, X>,
        driver: &'a mut driver::Local<'d>,
    ) -> Result<Self, Error> {
        let work = ctx.work;
        let writer = sealed::Writer::reserve(ctx, driver, sealed::Writer::<X>::ROOM)?;
        Ok(Self {
            work,
            slot: Lease::open(writer, ()),
        })
    }

    pub const fn room(&self) -> Geometry {
        sealed::Writer::<X>::ROOM
    }

    pub fn work(&self) -> app::Work<'turn, 'd> {
        self.work
    }

    pub fn wake_target(&self) -> ready::Target<'d> {
        self.slot.sink().context.source.0.wake_target()
    }

    pub fn driver(&mut self) -> &mut driver::Local<'d> {
        self.slot.parts_mut().0.context.driver
    }

    pub fn try_send<'body, S, const BRANCH: u8>(
        self,
        value: Tagged<'body, S, <X::Mode as exec::Mode>::Bound, X::Tag>,
    ) -> Sent<'body, S, <X::Mode as exec::Mode>::Bound, X::Tag>
    where
        X::Body: 'd,
        X::Tag: 'd,
        S: mem::raw::Convert<X::Body, BRANCH> + 'd,
    {
        let Some(work) = self.work.lease() else {
            return Err(write::defer(value, self.wake_target()));
        };
        let (writer, ()) = self.slot.into_parts();
        let geometry = value.get().0.geometry();
        writer.commit::<S, BRANCH, true>(value, geometry, work)
    }
}
