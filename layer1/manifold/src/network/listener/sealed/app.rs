use dope_core::dope_sys::io::reactor::event::Report;
use std::{ops::ControlFlow, pin};

use dope_core::{
    driver::{
        life::{self, finish::Finish},
        route::{self, kind::Any},
        schedule::{self, Turn},
        settings,
    },
    executor::{self, session::Permit},
    io::event::{self, Selected},
};

use crate::network::{
    conn::pool::{
        self,
        change::{self, close},
    },
    listener::{
        self, Input, Listener, Native, Wire,
        handler::{self, Application, events::Wake},
        runtime::{
            Phase, accept,
            control::{self, expire, sweep},
            ingress, policies,
        },
        topology,
        writer::{memory, phase},
    },
    wire::open,
};

use crate::network::listener::sealed::send;

#[repr(transparent)]
pub struct Dispatch<'a, T>(pin::Pin<&'a mut T>);

impl<'a, T> Dispatch<'a, T> {
    pub(in crate::network::listener) fn into_inner(self) -> pin::Pin<&'a mut T> {
        self.0
    }
}

// SAFETY: Listener retains accepts, receive, send and deadline owners through native quiescence.
unsafe impl<'w, 'd: 'w, P: topology::Spec<'w, 'd>> executor::raw::App<'d>
    for Listener<'_, 'w, 'd, P>
where
    Input<'w, 'd, P>: policies::Input<Wire<'w, 'd, P>>,
{
    type Access = Self;
    const ROUTES: settings::Routes = settings::Routes::singleton::<P::Id>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn shutdown<'i>(
        app: pin::Pin<&mut Self>,
        turn: Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        listener::Control { inner: app }.shutdown(turn, driver);
    }

    unsafe fn park<'app, 'driver, 'turn, 'i>(
        mut this: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        'd: 'driver + 'turn,
        Self: 'i,
    {
        sweep::<true, _>(this.as_mut(), turn.reborrow(), driver);
        sweep::<false, _>(this.as_mut(), turn.reborrow(), driver);
        let now = driver.driver_ref().clock().now();
        for _ in 0..Phase::COUNT {
            if turn.reborrow().maint().remaining() == 0 {
                return;
            }
            let phase = this.as_mut().project().schedule.next_phase();
            match phase {
                Phase::Accept => {
                    <Native<'w, 'd, P> as accept::Source>::park(
                        Dispatch(this.as_mut()),
                        turn.reborrow(),
                        driver,
                    );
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
            || this.owner.pool.egress.lanes.has_work()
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
            if !retained && let Some(until) = P::App::deadline(this.app, view.clock()) {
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

    fn dispatch<'event, 'i>(
        mut this: pin::Pin<&mut Self>,
        event: event::Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        _: Permit<'i, 'd>,
    ) -> ControlFlow<event::Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        match event.select() {
            Selected::RecvData(member) => {
                ingress::data(this.as_mut(), member, turn.reborrow(), &mut *driver)?;
            }
            Selected::RecvEof(member) => {
                ingress::done(this.as_mut(), member, turn.reborrow(), &mut *driver)
            }
            Selected::RecvCancelled(member) => {
                ingress::done(this.as_mut(), member, turn.reborrow(), &mut *driver)
            }
            Selected::RecvExhausted(member) => {
                ingress::done(this.as_mut(), member, turn.reborrow(), &mut *driver)
            }
            Selected::RecvStarved(member) => {
                ingress::done(this.as_mut(), member, turn.reborrow(), &mut *driver)
            }
            Selected::RecvFailed(member) => {
                ingress::done(this.as_mut(), member, turn.reborrow(), &mut *driver)
            }
            Selected::Send(member) => {
                let (token, result) = member.take_routed();
                send::pump_send(this.as_mut(), token, result, turn.reborrow(), &mut *driver)
            }
            other => <Native<'w, 'd, P> as accept::Source>::event(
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
            let Some((resident, mut recv)) = close::finish_recv::<_, _, _, Input<'w, 'd, P>, (), _>(
                &mut pool.slab,
                index,
                &mut pool.runtime,
                finish,
            ) else {
                continue;
            };
            let key = recv.rearm.key();
            let (output, queue) = pool.egress.lanes.bind_mut(key);
            queue.row.account().cancel(finish.region_token());
            let _ = pool.egress.flights.reclaim(&mut output.send.descriptor);
            let (native, state) = finish.regions();
            while let Some(head) = queue.front(native) {
                let body = head.pop();
                super::release_queued(
                    this.app.as_mut(),
                    key,
                    body,
                    handler::Disposition::Closed,
                    &writes.headers,
                    state,
                );
            }
            let (kind, body) = memory::DirectSlot::release(
                &mut output.send,
                writes,
                handler::Disposition::Closed,
                state,
            );
            recv.rearm.remove();
            resident.into_entry().retire().split(|row| {
                let state = change::finish::<_, _, _, Input<'w, 'd, P>, _, _>(
                    row,
                    recv,
                    &pool.pending,
                    &mut pool.runtime,
                    finish,
                );
                super::release_body(this.app.as_mut(), key, body, kind);
                drop(state);
            });
            output.failure = None;
        }
    }

    unsafe fn activate<'app, 'driver, 'turn, 'i>(
        mut app: pin::Pin<&'app mut Self>,
        target: route::Erased<'d, Any>,
        turn: Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        _: Permit<'i, 'd>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
        Self: 'i,
    {
        let target = driver
            .driver_ref()
            .targets::<P::Id>()
            .bind(target.slot(), target.epoch());
        ingress::resume(app.as_mut(), target, turn.reborrow(), driver);
        if let Some(now) = control::due(app.as_ref(), driver.context())
            && let ControlFlow::Break(wake) =
                control::admit_deadline(app.as_mut(), Some(target), now, turn.reborrow(), driver)
        {
            wake.wake();
            return ControlFlow::Break(());
        }
        {
            let (slab, egress, mut call) = listener::Dispatch::parts(app.as_mut().project(), turn);
            let key = pool::Parsed::from_target(target);
            let Ok((mut resident, recv)) = slab.try_entry(key) else {
                return ControlFlow::Break(());
            };
            let key = recv.rearm.key();
            let (output, queue) = egress.lanes.bind_mut(key);
            let (source, (app_conn, _)) = resident.get_mut();
            let scope = call.writer.scope(source, output, key, queue);
            Wake::Activate.dispatch::<P::Id, P::App>(
                call.app.as_mut(),
                app_conn,
                scope,
                driver.context(),
            );
            let _ = super::settle::<false, P::Id, P::App>(
                resident,
                recv,
                (ControlFlow::Continue(None), false),
                &mut call,
                output,
                queue,
                driver,
            );
        }
        phase::flush_dirty(app, turn, driver);
        ControlFlow::Break(())
    }
}
