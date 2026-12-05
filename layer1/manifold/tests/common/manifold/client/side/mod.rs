use dope_manifold::app::{Maintain, Park};
use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
use {
    crate::common::manifold::client::{self, Case},
    dope_core::driver::{
        self,
        route::{KeyTag, table::conn::Capacity},
        schedule::ready,
        settings::{self, claim, errors::Claim},
        storage,
    },
    dope_manifold::{
        client::{
            app::{self, connect::Full, failure::Observed, request, resume},
            close::{self, Reason},
            conn::{self},
            side::{self, registry},
        },
        network::wire,
    },
    dope_test::harness::{
        observe::Trace,
        signals::{LocalGateRef, Progress as _},
    },
    o3::{
        alloc,
        buffer::storage::{AllocError, Shared, inline},
        depot::map::direct,
        mem::slot,
    },
    std::task,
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
    pub(crate) registry: &'life registry::Registry<'d, Shared>,
    pub(crate) conn: LocalGateRef<'test>,
    pub(crate) pending: Option<conn::Id<'d, KeyTag<0>>>,
    pub(crate) armed: bool,
    pub(crate) done: LocalGateRef<'test>,
    pub(crate) closed: LocalGateRef<'test>,
    pub(crate) events: &'test Trace<Result<(), side::Error>, 4>,
}

impl<'d, const EAGER: bool> Maintain<'d> for &mut Case<Session<'_, '_, 'd, EAGER>> {
    fn park(self, _: Park<'_, '_, 'd>) {
        let Some(target) = self.state.pending else {
            return;
        };
        let Some(ready) = self.state.registry.ready_target() else {
            self.audit
                .faults
                .record(client::Error::Side(Error::Inactive));
            return;
        };
        if EAGER {
            if !self.state.armed {
                self.state.armed = true;
                ready.wake();
                return;
            }
            self.state.registry.abandon(target);
            self.state.pending = None;
            self.state.done.hit();
            return;
        }
        match self.state.registry.poll(target, ready.into()) {
            task::Poll::Pending => {}
            task::Poll::Ready(result) => {
                self.state.pending = None;
                self.state.events.record(result);
                self.state.done.hit();
            }
        }
    }
}

impl<'d, const EAGER: bool> app::Prepare<'d, (), inline::Bytes<16, u16>>
    for &mut Case<Session<'_, '_, 'd, EAGER>>
{
    fn prepare(self, out: app::Output<'_, 'd, (), inline::Bytes<16, u16>>) {
        let conn = self.state.conn.hits();
        let empty = out.queue.is_empty();
        if conn != 1 || !empty {
            self.audit.faults.record(client::Error::Side(Error::Flush {
                connected: conn,
                empty,
            }));
        }
    }
}

impl<const EAGER: bool> app::Stop for &mut Case<Session<'_, '_, '_, EAGER>> {
    fn stop(self) {
        let pending = self.state.pending.is_some();
        let done = self.state.done.hits();
        if pending || done != 1 {
            self.audit
                .faults
                .record(client::Error::Side(Error::Shutdown { pending, done }));
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const EAGER: bool> app::Application<'w, 'd, W>
    for Case<Session<'_, '_, 'd, EAGER>>
{
    type ConnState = ();
    type Continuation = resume::Retained;
    type Connect = Full;
    type Failure = Observed;
    type Send = inline::Bytes<16, u16>;
    type Requests = request::Disabled;

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send>> {
        Some(self)
    }

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send>> {
        Some(self.audit.send_counts::<false>())
    }

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, inline::Bytes<16, u16>>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(error));
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        _: &Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.state.closed.hit();
    }

    fn maintenance(&mut self) -> Option<impl Maintain<'d>> {
        Some(self)
    }

    fn stopping(&mut self) -> Option<impl app::Stop> {
        Some(self)
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const EAGER: bool> app::Connected<'w, 'd, W>
    for Case<Session<'_, '_, 'd, EAGER>>
{
    fn connect(
        &mut self,
        opened: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, inline::Bytes<16, u16>>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, _, lifetime, _) = opened.into_parts();
        let target = lifetime.connection();
        let Some(ready) = self.state.registry.ready_target() else {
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
            match self
                .state
                .registry
                .try_reserve(target, payload, ready.into())
            {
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
        self.state.pending = Some(target);
        ready.wake();
        self.state.conn.hit();
    }
}

impl<const EAGER: bool> client::Input for Session<'_, '_, '_, EAGER> {
    type Observation = ();

    fn quarantine(&self, _: Reason, audit: &client::Report) {
        let conn = self.conn.hits();
        if conn != 1 {
            audit
                .faults
                .record(client::Error::Side(Error::Quarantine(conn)));
        }
    }
}
