use std::{rc::Rc, task};

use dope_core::{
    driver::{
        route::{KeyTag, table::conn::Capacity},
        settings::{self, claim, errors::Claim},
        storage,
    },
    io::socket,
};
use dope_manifold::{
    app::Park,
    client::{
        app::{admit::Automatic, connect::Full, failure::Observed, request},
        attempt,
        close::Reason,
        conn,
        session::{self, Output, Retirement, Scheduling, Target, app::drain::Ready, turns},
        side::{self, registry},
    },
};
use dope_manifold::network::connection::egress;
use dope_net::link::egress::data::Inline;
use dope_test::harness::{
    observe::Trace,
    signals::{LocalGateRef, Progress as _},
};
use o3::alloc;
use o3::base::cell::region;
use o3::buffer::storage::Shared;
use o3::depot::map::direct;

use crate::common::scenario::case::PendingSession;
use crate::common::{
    contract::codec,
    manifold::client::{Report, error},
};

pub mod limited;
pub mod retry;

#[derive(Debug)]
pub enum Error {
    Flush { connected: u32, empty: bool },
    Quarantine(u32),
    Shutdown { pending: bool, done: u32 },
}

pub struct Intent<'d> {
    pub(crate) target: conn::Id<'d, KeyTag<0>>,
    pub(crate) payload: Shared,
}

impl<'d> registry::Intent<'d> for Intent<'d> {
    type Payload = Shared;

    fn target(&self) -> conn::Id<'d, KeyTag<0>> {
        self.target
    }

    fn into_payload(self) -> Self::Payload {
        self.payload
    }
}

pub struct Storage(pub(crate) Capacity);

impl settings::Resource for Storage {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, Claim> {
        Ok(needs)
    }
}

impl storage::Plan for Storage {
    type Output<'p, 'd>
        = registry::Registry<'d, Intent<'d>>
    where
        Self: 'd,
        'd: 'p;
}

impl storage::Claimless for Storage {}

impl storage::Create for Storage {
    type Error = alloc::Error;

    fn try_build<'p, 'd>(
        self,
        _: storage::Context<'_, 'd>,
    ) -> Result<Self::Output<'p, 'd>, Self::Error>
    where
        Self: 'd,
        'd: 'p,
    {
        registry::Registry::try_new(self.0)
    }
}

pub struct Session<'test, 'life, 'd> {
    pub(crate) audit: Rc<Report>,
    pub(crate) registry: &'life registry::Registry<'d, Intent<'d>>,
    pub(crate) conn: LocalGateRef<'test>,
    pub(crate) pending: Option<conn::Id<'d, KeyTag<0>>>,
    pub(crate) eager: bool,
    pub(crate) armed: bool,
    pub(crate) done: LocalGateRef<'test>,
    pub(crate) closed: LocalGateRef<'test>,
    pub(crate) events: &'test Trace<Result<(), side::Error>, 4>,
}

impl<'d> session::Session<'d> for PendingSession<Session<'_, '_, 'd>> {
    type Codec = codec::Pending;
    type Connect = Full;
    type Requests = request::Disabled;
    type ConnState = ();
    type Failure = Observed;
    type Receipt = ();
    type Send = Inline<16>;
    fn codec(&self) -> &Self::Codec {
        &codec::Pending
    }
}

impl<'d> Output<'d> for PendingSession<Session<'_, '_, 'd>> {
    fn flush<'w, W: dope_manifold::network::wire::Spec + 'w>(
        &mut self,
        context: &mut turns::Context<
            '_,
            'd,
            Self::ConnState,
            Self::Send,
            dope_core::driver::route::KeyTag<0>,
        >,
        _: dope_manifold::client::session::Input,
        _: &W::Connection<'w, dope_core::driver::route::KeyTag<0>>,
    ) {
        let conn = self.conn.hits();
        let empty = context.sink.is_empty();
        if conn != 1 || !empty {
            self.audit.faults.record(error::Error::Side(Error::Flush {
                connected: conn,
                empty,
            }));
        }
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.audit.record_sent();
    }

    fn cancel(
        &mut self,
        _: o3::mem::slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.audit.cancelled();
    }
}

impl<'d> session::Connected<'d> for PendingSession<Session<'_, '_, 'd>> {
    type Activation = Automatic;

    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        _: socket::Addr,
        context: turns::Startup<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        let target = context.connection();
        let ready = self
            .registry
            .ready_target()
            .expect("side registry is running");
        for duplicate in [false, true] {
            let payload = Shared::try_copy(b"cancel").expect("allocate side payload");
            let address = payload.as_ref().as_ptr();
            match self
                .registry
                .try_reserve(Intent { target, payload }, ready.into())
            {
                Ok(()) => assert!(!duplicate, "duplicate reservation must fail"),
                Err(rejected) => {
                    assert!(duplicate, "initial reservation must succeed");
                    assert!(matches!(
                        rejected.cause(),
                        registry::Cause::Slot(direct::Error::Occupied { key, stored })
                            if key == stored && key.index() == target.index()
                    ));
                    let (intent, _) = rejected.into_parts();
                    assert!(intent.target == target, "returned reservation target");
                    assert_eq!(
                        intent.payload.as_ref().as_ptr(),
                        address,
                        "returned payload"
                    );
                }
            }
        }
        self.pending = Some(target);
        ready.wake();
        self.conn.hit();
    }
}

impl AsRef<Report> for Session<'_, '_, '_> {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

impl<'d> Retirement<'d> for PendingSession<Session<'_, '_, 'd>> {
    type Drain = Ready;

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        self.audit.faults.record(error::Error::Receive(error));
    }

    fn quarantine(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let conn = self.conn.hits();
        if conn != 1 {
            self.audit
                .faults
                .record(error::Error::Side(Error::Quarantine(conn)));
        }
    }

    fn disconnect(&mut self, _: turns::Retired<'_, 'd, Self::ConnState, KeyTag<0>, Self>) {
        self.closed.hit();
    }
}

impl<'d> Scheduling<'d> for PendingSession<Session<'_, '_, 'd>> {
    fn park(&mut self, _: &mut Park<'_, '_, 'd>) {
        let Some(target) = self.pending else {
            return;
        };
        let ready = self
            .registry
            .ready_target()
            .expect("side registry is running");
        if self.eager {
            if !self.armed {
                self.armed = true;
                ready.wake();
                return;
            }
            self.registry.abandon(target);
            self.pending = None;
            self.done.hit();
            return;
        }
        match self.registry.poll(target, ready.into()) {
            task::Poll::Pending => {}
            task::Poll::Ready(result) => {
                self.pending = None;
                self.events.record(result);
                self.done.hit();
            }
        }
    }

    fn shutdown(&mut self) {
        let pending = self.pending.is_some();
        let done = self.done.hits();
        if pending || done != 1 {
            self
                .audit
                .faults
                .record(error::Error::Side(Error::Shutdown { pending, done }));
        }
    }
}

impl<'d> Target<'d, KeyTag<0>, 1> for PendingSession<Session<'_, '_, 'd>> {}
