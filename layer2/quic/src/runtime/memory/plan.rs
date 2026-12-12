use crate::runtime::memory::{BindError, LinkPlan, PlanError, Run, Work, linkplan::Limits};
use crate::{
    conn::{id, life::accept},
    runtime::{
        endpoint::{Endpoint, owner},
        mux::{app::Driver, builder, handler},
    },
    stream,
};
use dope::core::{
    driver::{
        self,
        route::{self, indices::SlotIndex},
        schedule::ready,
        settings::{self, claim, errors::Claim},
    },
    executor::work::Cycle,
};
use o3::base::num::Epoch;
use ready::task::owner::Capacity;
use std::{net, num};

#[derive(Clone, Copy)]
pub struct Plan<const ID: u8> {
    mux: builder::Plan,
    link: Limits,
}

impl<const ID: u8> Plan<ID> {
    pub fn try_new(
        conns: usize,
        outgoing: usize,
        bytes: usize,
        links: usize,
        resident: u32,
    ) -> Result<Self, PlanError> {
        let mux = builder::Plan::try_new(conns, outgoing, bytes).map_err(PlanError::Mux)?;
        let entries = u32::try_from(links)
            .ok()
            .and_then(num::NonZero::new)
            .ok_or(PlanError::LinkCapacity {
                actual: links,
                maximum: u32::MAX as usize,
            })?;
        let flight = num::NonZero::new(resident).ok_or(PlanError::Flight { actual: resident })?;
        if (entries.get() as usize)
            .checked_mul(flight.get() as usize)
            .is_none()
        {
            return Err(PlanError::Retained {
                capacity: links,
                flight: flight.get(),
            });
        }
        if entries.get() < 2 || entries.get() as usize > mux.outgoing() {
            return Err(PlanError::LinkRange {
                actual: entries,
                minimum: 2,
                maximum: mux.outgoing(),
            });
        }
        Ok(Self {
            mux,
            link: Limits { entries, flight },
        })
    }

    pub fn bind_client<'d, const CLIENT: u8, H>(
        self,
        handler: H,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        Endpoint<'d, CLIENT, H, stream::RecvBuffer<'d, false>, (), owner::Owned, ()>,
        builder::Failure,
    >
    where
        H: handler::Handler<'d, CLIENT, stream::RecvBuffer<'d, false>, id::Driver<'d>>,
    {
        let mux = self.mux.router(handler, None, driver)?;
        Ok(Endpoint {
            input: (),
            mux,
            app: (),
            transport: (),
        })
    }

    pub const fn link<const FROM: u8, const TO: u8>(
        self,
        local: net::SocketAddr,
        peer: net::SocketAddr,
    ) -> LinkPlan<FROM, TO> {
        LinkPlan {
            limits: self.link,
            local,
            peer,
        }
    }

    pub fn binding<'d>(&self, driver: driver::Reference<'d>) -> driver::Binding<'d> {
        driver::Binding::new(driver.timer(), self.mux.owners())
    }

    pub fn bind<'d, H, A>(
        self,
        auth: accept::Authority<ID>,
        handler: H,
        app: A,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        Endpoint<'d, ID, H, stream::RecvBuffer<'d, false>, Run<'d, ID, A>, owner::Owned, ()>,
        BindError,
    >
    where
        H: handler::Handler<'d, ID, stream::RecvBuffer<'d, false>, id::Driver<'d>>,
        A: Driver<'d, H, ID, stream::RecvBuffer<'d, false>>,
    {
        let mux = self
            .mux
            .router(handler, Some(auth), driver)
            .map_err(BindError::Mux)?;
        let view = driver.driver_ref();
        let target = view
            .targets::<route::KeyTag<ID>>()
            .bind(SlotIndex::ZERO, Epoch::INITIAL);
        let ready = view
            .ready()
            .make_slot(target.dispatch())
            .map_err(BindError::Ready)?;
        Ok(Endpoint {
            input: (),
            mux,
            app: Run {
                app,
                work: Work::FIRST,
                ready,
            },
            transport: (),
        })
    }
}

impl<const ID: u8> settings::Resource for Plan<ID> {
    type Domains = ();

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, Claim> {
        let conns = self.mux.owners();
        let tasks = Capacity::new(conns.count().saturating_add(1));
        needs.include(
            claim::Claim::new(settings::Routes::singleton::<route::KeyTag<ID>>())
                .schedule(settings::Schedule::new(tasks.into(), conns.into())),
        )
    }
}
