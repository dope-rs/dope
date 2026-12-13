use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::io::event::Dispatch;
use std::{cell::Cell, marker::PhantomData, ops::ControlFlow, task};

use dope_core::{
    driver::{
        route::{self, KeyTag, kind::Any},
        schedule::{self, ready},
    },
    executor,
    io::event::Kind,
};
use dope_manifold::client::{
    conn,
    side::{self, registry},
};
use dope_test::harness::signals::LocalGateRef;
use o3::buffer::storage::{AllocError, Shared};

use crate::common::manifold::client::side::driver::{Driver, Scenario, Step};
use crate::common::{
    Reported,
    manifold::client::{self, finish::close::observe::Events},
};

enum Phase {
    Waiting,
    Native,
    Running,
    Stopping,
}

pub struct Retry<'a, 'd> {
    registry: &'a registry::Table<'d, Shared>,
    events: &'a Cell<Events<'d>>,
    done: LocalGateRef<'a>,
    audit: &'a client::Report,
    phase: Phase,
    pending: [Option<conn::Id<'d, KeyTag<0>>>; 2],
}

impl<'a, 'd> Retry<'a, 'd> {
    pub fn reserve(
        registry: &registry::Table<'d, Shared>,
        targets: [conn::Id<'d, KeyTag<0>>; 2],
        bytes: &[u8],
        ready: ready::Target<'d>,
    ) -> Result<(), AllocError> {
        for target in targets {
            let payload = Shared::try_copy(bytes)?;
            assert!(registry.try_reserve(target, payload, ready.into()).is_ok());
        }
        Ok(())
    }

    pub fn install<M>(
        inner: M,
        registry: &'a registry::Table<'d, Shared>,
        events: &'a Cell<Events<'d>>,
        done: LocalGateRef<'a>,
        audit: &'a client::Report,
    ) -> Driver<M, Self> {
        Driver {
            inner,
            state: Self {
                registry,
                events,
                done,
                audit,
                phase: Phase::Waiting,
                pending: [None; 2],
            },
        }
    }
}

impl<'d, M> Scenario<'d, M> for Retry<'_, 'd>
where
    M: executor::raw::App<'d, Scope = PhantomData<KeyTag<0>>, ParkPlan = ()>,
{
    fn park(&mut self, mut step: Step<'_, '_, 'd, M, impl Report<Event = Reported>>) {
        let turn = step.turn();
        step.park();
        if matches!(self.phase, Phase::Waiting)
            && turn.maint().remaining() >= 16
            && turn.app().remaining() >= 4
            && let Ok(targets) = Events::targets(self.events)
        {
            let Some(ready) = self.registry.ready_target() else {
                self.audit
                    .faults
                    .record(client::Error::Side(super::Error::Inactive));
                return;
            };
            for (bytes, abandon) in [(b"old".as_slice(), true), (b"cancel".as_slice(), false)] {
                if let Err(cause) = Self::reserve(self.registry, targets, bytes, ready) {
                    self.audit
                        .faults
                        .record(client::Error::Side(super::Error::Allocation(cause)));
                    return;
                }
                let before = turn.app().remaining();
                step.park();
                assert_eq!(before - turn.app().remaining(), 2, "attempts for {bytes:?}");
                if abandon {
                    for target in targets {
                        self.registry.abandon(target);
                    }
                    step.park();
                }
            }
            for target in targets {
                assert!(self.registry.poll(target, ready.into()).is_pending());
            }
            self.pending = targets.map(Some);
            self.phase = Phase::Native;
        }
        if matches!(self.phase, Phase::Running)
            && let Some(ready) = self.registry.ready_target()
        {
            for pending in &mut self.pending {
                if let Some(target) = *pending
                    && let task::Poll::Ready(result) = self.registry.poll(target, ready.into())
                {
                    assert!(result.is_ok(), "native side request completes");
                    *pending = None;
                    self.done.hit();
                }
            }
            if self.pending.iter().all(Option::is_none) {
                self.phase = Phase::Stopping;
                ready.wake();
            }
        }
    }

    fn dispatch<'e>(
        &mut self,
        mut step: Step<'_, '_, 'd, M, impl Report<Event = Reported>>,
        done: Dispatch<'e, 'd, M::Scope>,
    ) -> ControlFlow<Dispatch<'e, 'd, M::Scope>> {
        let turn = step.turn();
        let check = matches!(self.phase, Phase::Native) && matches!(&*done, Kind::Socket(_));
        let result = step.dispatch(done);
        if check {
            assert!(result.is_continue(), "native creation consumed");
            assert!(turn.maint().remaining() >= 2, "retry quota available");
            for limit in [0, 1] {
                {
                    let _share = turn.maint().share::<{ schedule::LIMIT }>();
                    if limit == 0 {
                        while turn.maint().permit().is_some() {}
                    }
                    assert_eq!(turn.maint().remaining(), limit);
                    let before = turn.app().remaining();
                    step.park();
                    assert_eq!(
                        turn.app().remaining(),
                        before,
                        "partial retry promotion must not submit"
                    );
                    assert!(step.is_runnable(), "unpromoted due retries remain runnable");
                }
            }
            self.phase = Phase::Running;
        }
        result
    }

    fn activate(
        &mut self,
        mut step: Step<'_, '_, 'd, M, impl Report<Event = Reported>, route::Erased<'d, Any>>,
    ) -> ControlFlow<()> {
        let turn = step.turn();
        if matches!(self.phase, Phase::Stopping)
            && let Some(ready) = self.registry.ready_target()
        {
            let targets = match Events::targets(self.events) {
                Ok(targets) => targets,
                Err(count) => {
                    self.audit
                        .faults
                        .record(client::Error::Side(super::Error::Targets(count)));
                    return ControlFlow::Break(());
                }
            };
            if let Err(cause) = Self::reserve(self.registry, targets, b"closed", ready) {
                self.audit
                    .faults
                    .record(client::Error::Side(super::Error::Allocation(cause)));
                return ControlFlow::Break(());
            }
            {
                let _share = turn.maint().share::<{ schedule::LIMIT }>();
                while turn.maint().permit().is_some() {}
                step.shutdown();
            }
            let before = turn.app().remaining();
            let (handled, mut step) = step.activate();
            assert_eq!(
                turn.app().remaining(),
                before,
                "closed intake must not submit"
            );
            step.shutdown();
            for target in targets {
                assert!(matches!(
                    self.registry.poll(target, ready.into()),
                    task::Poll::Ready(Err(side::Error::IntakeClosed))
                ));
                self.done.hit();
            }
            return handled;
        }
        step.activate().0
    }
}
