use dope_core::dope_sys::io::reactor::event::Report;
use std::{ops::ControlFlow, pin};

use dope_core::{
    driver::{
        life::{self, finish::Finish},
        route::{self, Identity, kind::Any},
        schedule::{self, Turn},
        settings,
    },
    executor,
    io::event::{Dispatch, Selected},
};

use crate::{
    app::env,
    network::{
        conn::{
            egress::credit,
            pool::change::{self, close},
        },
        listener::{
            self, Listener, handler,
            runtime::{
                Phase, accept,
                control::{expire, sweep},
                ingress, policies,
            },
            writer::{memory, phase},
        },
        wire::open,
    },
};

mod send;

// SAFETY: Listener retains accepts, receive, send and deadline owners through native quiescence.
unsafe impl<'w, 'd: 'w, ID: Identity, A, E> executor::raw::App<'d>
    for Listener<'_, 'w, 'd, ID, A, E>
where
    A: handler::Application<'w, 'd, ID>,
    A::Input: policies::Input<A::Wire>,
    E: env::Spec<Wire = A::Wire>,
    A::Peer: handler::For<listener::Socket<E>>,
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn shutdown(
        mut app: pin::Pin<&mut Self>,
        turn: Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        {
            let fields = app.as_mut().project();
            fields.schedule.shutdown();
            fields.accept.stop_accept(&mut *driver);
        }
        sweep::<false, _, _, _>(app, turn, &mut *driver);
    }

    unsafe fn park<'app, 'driver, 'turn>(
        mut this: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        sweep::<true, _, _, _>(this.as_mut(), turn.reborrow(), driver);
        sweep::<false, _, _, _>(this.as_mut(), turn.reborrow(), driver);
        let now = driver.driver_ref().clock().now();
        for _ in 0..Phase::COUNT {
            if turn.reborrow().maint().remaining() == 0 {
                return;
            }
            let phase = this.as_mut().project().schedule.next_phase();
            match phase {
                Phase::Accept => {
                    // SAFETY: the executor pins and retains this installed listener through quiescence.
                    unsafe {
                        <A::Native as accept::raw::Source>::park(
                            this.as_mut(),
                            turn.reborrow(),
                            driver,
                        )
                    };
                }
                Phase::Ingress => {
                    Self::flush(this.as_mut(), turn.reborrow(), driver);
                }
                Phase::Credit => this
                    .as_ref()
                    .project_ref()
                    .owner
                    .pool
                    .egress
                    .lanes
                    .pool
                    .credit
                    .maintain(driver.context().region_token(), turn.reborrow().maint()),
                Phase::Dirty => phase::flush_dirty(this.as_mut(), turn.reborrow(), driver),
                Phase::Deadline => {
                    expire(this.as_mut(), now, turn.reborrow(), driver);
                }
            }
        }
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = app.project_ref();
        if !this.owner.pool.is_send_idle()
            || this.owner.pool.slab.pending() != 0
            || open::Runtime::is_ready(&this.owner.pool.runtime)
            || this.owner.pool.egress.lanes.pool.credit.has_work()
            || (STOP && this.schedule.is_closing())
        {
            return ControlFlow::Break(());
        }
        let retained = STOP
            && this.schedule.is_done()
            && (this.accept.is_active() || !this.owner.pool.slab.is_empty());
        if !retained && this.schedule.is_sealing() {
            return ControlFlow::Break(());
        }
        let io = this
            .accept
            .progress(this.owner.pool.slab.available(), this.owner.pool.driver)?;
        let retry = this.accept.retry.as_ref();
        if let Some(waits) = state {
            if let Some(until) = this.owner.deadlines.earliest() {
                waits.until(until);
            }
            if !retained && let Some(until) = A::deadline(this.app, view.clock()) {
                waits.until(until);
            }
            if let Some(until) = retry {
                waits.until(*until);
            }
            if retained || io || !this.owner.pool.slab.is_empty() {
                waits.event(view.regions().0.proof());
            }
        }
        ControlFlow::Continue(())
    }

    fn dispatch<'event>(
        mut this: pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        match event.select() {
            Selected::RecvData(member) => {
                ingress::data(this.as_mut(), member, turn.reborrow(), &mut *driver)?;
            }
            Selected::RecvEof(member) => ingress::done::<true, _, _, _, _, _>(
                this.as_mut(),
                member,
                turn.reborrow(),
                &mut *driver,
            ),
            Selected::RecvCancelled(member) => ingress::done::<false, _, _, _, _, _>(
                this.as_mut(),
                member,
                turn.reborrow(),
                &mut *driver,
            ),
            Selected::RecvExhausted(member) => ingress::done::<false, _, _, _, _, _>(
                this.as_mut(),
                member,
                turn.reborrow(),
                &mut *driver,
            ),
            Selected::RecvStarved(member) => ingress::done::<false, _, _, _, _, _>(
                this.as_mut(),
                member,
                turn.reborrow(),
                &mut *driver,
            ),
            Selected::RecvFailed(member) => ingress::done::<false, _, _, _, _, _>(
                this.as_mut(),
                member,
                turn.reborrow(),
                &mut *driver,
            ),
            Selected::Send(member) => {
                let (token, result) = member.take_routed();
                send::pump_send(this.as_mut(), token, result, turn.reborrow(), &mut *driver)
            }
            other => <A::Native as accept::raw::Source>::event(
                this.as_mut(),
                other,
                turn.reborrow(),
                driver,
            )?,
        }
        Self::flush(this.as_mut(), turn.reborrow(), &mut *driver);
        phase::flush_dirty(this, turn.reborrow(), &mut *driver);
        ControlFlow::Continue(())
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        let mut this = app.project();
        this.accept.finish(this.owner.pool.driver, finish);
        let listener::Owner { pool, writes, .. } = this.owner;
        let Some(cap) = pool.slab.finish(finish.credit()) else {
            return;
        };
        for index in cap {
            let Some((resident, mut recv)) = close::finish_recv::<ID, A::Wire, _, A::Input, (), _>(
                &mut pool.slab,
                pool.keys,
                index,
                &mut pool.runtime,
                finish,
            ) else {
                continue;
            };
            let key = recv.rearm.key();
            let (output, queue) = pool.egress.lanes.bind_mut(key);
            credit::Lane::new(queue).cancel(finish.region_token());
            drop(output.send.descriptor.take());
            let (native, _) = finish.regions();
            while let Some(body) = queue.pop_front(native) {
                super::release_queued(
                    this.app.as_mut(),
                    key,
                    body,
                    handler::Disposition::Closed,
                    &writes.headers,
                );
            }
            let (kind, body) = memory::raw::DirectSlot::release::<_, true>(
                &mut output.send,
                writes,
                handler::Disposition::Closed,
            );
            recv.rearm.remove();
            let mut backing = resident.into_entry().retire().into_uninit();
            // SAFETY: finish_recv drained the matching receive owner; backing retains the slot.
            let state = unsafe {
                change::raw::finish::<ID, A::Wire, _, A::Input, _, _>(
                    backing.get_mut(),
                    recv,
                    &pool.pending,
                    &mut pool.runtime,
                    finish,
                )
            };
            super::release_body(this.app.as_mut(), key, body, kind);
            drop(state);
            output.failure = None;
        }
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        target: route::Erased<'d, Any>,
        turn: Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        let target = driver
            .driver_ref()
            .targets::<ID>()
            .bind(target.slot(), target.epoch());
        // SAFETY: the activation retains this exact installed listener and its route.
        unsafe { handler::raw::activate(app, target, turn, &mut *driver) };
        ControlFlow::Break(())
    }
}
