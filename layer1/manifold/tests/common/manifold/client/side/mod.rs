use std::{convert::Infallible, rc::Rc, task};

use dope_core::driver::{
    self,
    route::{KeyTag, table::conn::Capacity},
    schedule::{app::Work, ready},
    settings::{self, claim, errors::Claim},
    storage,
};
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt,
        close::{self, Reason},
        conn,
        open::Exhaustion,
        session::{self, response::work},
        side::{self, registry},
    },
    network::{conn::egress, wire},
};
use dope_net::link::egress::data::Inline;
use dope_test::harness::{
    observe::Trace,
    signals::{LocalGateRef, Progress as _},
};
use o3::{
    alloc,
    base::cell::region,
    buffer::{
        resident,
        storage::{AllocError, Shared},
    },
    depot::map::direct,
    mem::slot,
};

use crate::common::{
    contract::codec,
    manifold::client::{self, Report},
};

mod limited;
mod retry;
pub use limited::Limited;
pub use retry::Retry;

#[derive(Debug)]
pub enum Error {
    Inactive,
    Allocation(AllocError),
    Targets(usize),
    Flush { connected: u32, empty: bool },
    Quarantine(u32),
    Shutdown { pending: bool, done: u32 },
}

pub struct Storage(pub(crate) Capacity);

impl settings::Resource for Storage {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, Claim> {
        Ok(needs)
    }
}

impl storage::Plan for Storage {
    type Output<'p, 'd>
        = registry::Registry<'d, Shared>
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

pub struct Session<'test, 'life, 'd, const EAGER: bool> {
    pub(crate) audit: Rc<Report>,
    pub(crate) registry: &'life registry::Registry<'d, Shared>,
    pub(crate) conn: LocalGateRef<'test>,
    pub(crate) pending: Option<conn::Id<'d, KeyTag<0>>>,
    pub(crate) armed: bool,
    pub(crate) done: LocalGateRef<'test>,
    pub(crate) closed: LocalGateRef<'test>,
    pub(crate) events: &'test Trace<Result<(), side::Error>, 4>,
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const EAGER: bool> app::Application<'w, 'd, W>
    for Session<'_, '_, 'd, EAGER>
{
    type ConnState = ();
    type Continuation = resume::Retained;
    type Receipt = ();
    type Connect = Full;
    type Failure = Observed;
    type Send = Inline<16>;
    type Requests = request::Disabled;

    fn flush(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: ready::Target<'d>,
        queue: egress::Queue<'_, 'd, Inline<16>>,
        _: &mut driver::Local<'d>,
        _: session::Input,
        _: &W::Connection<'w, KeyTag<0>>,
    ) {
        let conn = self.conn.hits();
        let empty = queue.is_empty();
        if conn != 1 || !empty {
            self.audit.faults.record(client::Error::Side(Error::Flush {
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
        _: slot::Occupied<'_, Inline<16>>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.audit.cancelled();
    }

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Inline<16>>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(error));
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
                .record(client::Error::Side(Error::Quarantine(conn)));
        }
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut (),
        _: &Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.closed.hit();
    }

    fn park(
        &mut self,
        _: Work<'_, 'd>,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let Some(target) = self.pending else {
            return;
        };
        let Some(ready) = self.registry.ready_target() else {
            self.audit
                .faults
                .record(client::Error::Side(Error::Inactive));
            return;
        };
        if EAGER {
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
            self.audit
                .faults
                .record(client::Error::Side(Error::Shutdown { pending, done }));
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const EAGER: bool> app::Connected<'w, 'd, W>
    for Session<'_, '_, 'd, EAGER>
{
    fn connect(
        &mut self,
        opened: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Inline<16>>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, _, lifetime, _) = opened.into_parts();
        let target = lifetime.connection();
        let Some(ready) = self.registry.ready_target() else {
            self.audit
                .faults
                .record(client::Error::Side(Error::Inactive));
            return;
        };
        for repeat in [false, true] {
            let payload = match Shared::try_copy(b"cancel") {
                Ok(value) => value,
                Err(cause) => {
                    self.audit
                        .faults
                        .record(client::Error::Side(Error::Allocation(cause)));
                    return;
                }
            };
            let address = payload.as_ref().as_ptr();
            match self.registry.try_reserve(target, payload, ready.into()) {
                Ok(()) => assert!(!repeat, "duplicate reservation must fail"),
                Err(rejected) => {
                    assert!(repeat, "initial reservation must succeed");
                    assert!(matches!(
                    rejected.cause(),
                    registry::Cause::Slot(direct::Error::Occupied { key, stored })
                    if key == stored && key.index() == target.index()
                    ));
                    let (returned, payload, _) = rejected.into_parts();
                    assert!(returned == target, "returned reservation target");
                    assert_eq!(payload.as_ref().as_ptr(), address, "returned payload");
                }
            }
        }
        self.pending = Some(target);
        ready.wake();
        self.conn.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const EAGER: bool> app::Failed<'w, 'd, W>
    for Session<'_, '_, 'd, EAGER>
{
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const EAGER: bool> app::Exhausted<'w, 'd, W>
    for Session<'_, '_, 'd, EAGER>
{
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Exhaust(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const EAGER: bool> session::Parser<'w, 'd, W>
    for Session<'_, '_, 'd, EAGER>
{
    type Codec = codec::Pending;
    type Pending = Infallible;

    fn codec(&self) -> &Self::Codec {
        &codec::Pending
    }

    fn decode<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        _: &conn::Closing,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Inline<16>>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.next(work, false)? {
            return Ok(false);
        }
        let next = input.wait(None);
        input.direct();
        next
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Inline<16>>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.admit(work) {
            return Ok(false);
        }
        if !input.parts().0.as_ref().is_empty() {
            close.request(close::Directive::reconnect(Reason::Protocol));
        }
        input.clear(&codec::Pending);
        Ok(true)
    }
}
