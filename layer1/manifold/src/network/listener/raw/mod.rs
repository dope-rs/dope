use dope_core::dope_sys::io::reactor::event::Report;
use std::{ops::ControlFlow, pin, ptr};

use dope_core::{
    control,
    driver::{
        life::{self, finish::Finish},
        retained::{accept::Readiness, arm},
        route::{self, Identity, kind::Any},
        schedule::{self, Turn},
        settings,
    },
    executor,
    io::event::{Dispatch, Selected},
};
use o3::depot::capacity;

use crate::{
    app::env,
    network::{
        conn::{
            egress::credit,
            pool::{
                change::{self, close},
                recv::{
                    input,
                    storage::{self, tail},
                },
            },
            slot::types,
        },
        listener::{
            self, AcceptError, Listener, handler,
            runtime::{
                Phase,
                accept::{mode, open::tune, phase::accept},
                control::{admit, expire, shutdown},
                ingress, policies,
            },
            writer::{self, phase, phase::send::pump_send},
        },
        wire::{
            self, open,
            receive::{Policy, reserve::Kind},
        },
    },
};

mod owned;
pub use owned::Owned;
pub(in crate::network::listener) use owned::{Gate, Lease};

/// Restricted access view for an installed listener application.
/// # Safety
/// The view cannot move or release retained storage, nor extend the borrow to `'d`.
pub unsafe trait Control<'d, ID: Identity>: Sized {
    type View<'step>
    where
        Self: 'step,
        'd: 'step;

    /// # Safety
    /// The pinned application belongs to this installed listener for the entire returned borrow.
    unsafe fn root<'step>(app: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step;
}

// SAFETY: Control cannot move or release the listener or retained buffers.
unsafe impl<'watch, 'w, 'd: 'w, ID: Identity, A, E> control::raw::Project<'d>
    for Listener<'watch, 'w, 'd, ID, A, E>
where
    Self: executor::raw::App<'d>,
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    type View<'step>
        = listener::Control<'step, 'watch, 'w, 'd, ID, A, E>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(owner: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        listener::Control { inner: owner }
    }
}
// SAFETY: Listener retains accepts, receive, send and deadline owners through native quiescence.
unsafe impl<'watch, 'w, 'd: 'w, ID: Identity, A, E> executor::raw::App<'d>
    for Listener<'watch, 'w, 'd, ID, A, E>
where
    A: handler::Application<'w, 'd, ID>,
    A::Input: policies::Input<A::Wire>,
    E: env::Spec<Wire = A::Wire>,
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
        shutdown(app, turn, &mut *driver);
    }

    unsafe fn park<'app, 'driver, 'turn>(
        mut this: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        admit(this.as_mut(), turn.reborrow(), driver);
        shutdown(this.as_mut(), turn.reborrow(), driver);
        let now = driver.driver_ref().clock().now();
        for _ in 0..Phase::COUNT {
            if turn.reborrow().maint().remaining() == 0 {
                return;
            }
            let phase = this.as_mut().project().schedule.next_phase();
            match phase {
                Phase::Accept => {
                    let work = turn.reborrow().maint();
                    let sent = 'accept: {
                        let fields = this.as_mut().project();
                        if fields.accept.as_ref().get_ref().mode.is_stopped() {
                            let runnable = match &fields.accept.as_ref().get_ref().mode {
                                mode::Mode::Multishot { arm, .. } => arm.progress().is_break(),
                                mode::Mode::Oneshot(lanes) => lanes.entries.progress().is_break(),
                            };
                            if runnable && let Some(_permit) = work.permit() {
                                fields.accept.stop_accept(driver);
                            }
                            break 'accept Ok(());
                        }
                        let this = fields.accept.project();
                        let ready = match *this.retry {
                            Some(until) if !until.is_due(driver.driver_ref().clock().now()) => {
                                false
                            }
                            Some(_) => {
                                *this.retry = None;
                                true
                            }
                            None => true,
                        };
                        let Some(fd) = this.fd.as_ref().get_ref() else {
                            break 'accept Ok(());
                        };
                        match this.mode {
                            mode::Mode::Multishot { arm, .. } => {
                                if arm.is_live() {
                                    if arm.progress().is_break()
                                        && let Some(_permit) = work.permit()
                                    {
                                        arm.stop(driver);
                                    }
                                    break 'accept Ok(());
                                }
                                if !ready
                                    || fields.owner.pool.slab.available() == capacity::Count::EMPTY
                                {
                                    break 'accept Ok(());
                                }
                                let Some(work) = work.lease() else {
                                    break 'accept Ok(());
                                };
                                arm.restart();
                                let Some(arming) = arm.begin() else {
                                    break 'accept Ok(());
                                };
                                let sent = arming.accept(driver.context(), this.flights, fd);
                                let _ = work.into_parts();
                                if let arm::Submission::Failed(error) = sent {
                                    break 'accept Err(error);
                                }
                            }
                            mode::Mode::Oneshot(lanes) => {
                                if !ready {
                                    break 'accept Ok(());
                                }
                                let mut left = lanes.demand(fields.owner.pool.slab.available());
                                for _ in 0..lanes.entries.capacity() {
                                    if left == 0 || work.remaining() == 0 {
                                        break;
                                    }
                                    let Some(mode::Turn {
                                        ordinal,
                                        lane,
                                        cursor,
                                    }) = lanes.next()
                                    else {
                                        break;
                                    };
                                    let Some(work) = work.lease() else {
                                        break;
                                    };
                                    let Some(arming) = lane.begin() else {
                                        continue;
                                    };
                                    // SAFETY: the installed listener owner retains this exact
                                    // pinned lane through terminal completion or quiescence.
                                    let admitted = unsafe {
                                        arming.submit(driver.context(), this.flights, fd)
                                    };
                                    let _ = work.into_parts();
                                    match admitted {
                                        arm::Submission::Armed => left -= 1,
                                        arm::Submission::Deferred => {
                                            *cursor = ordinal;
                                            break;
                                        }
                                        arm::Submission::Failed(error) => {
                                            break 'accept Err(error);
                                        }
                                    };
                                }
                            }
                        }
                        Ok(())
                    };
                    if let Err(error) = sent {
                        this.as_mut()
                            .project()
                            .accept
                            .failed(AcceptError::Submit(error));
                        this.as_mut().seal(driver);
                    }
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
        let accept = this.accept.project_ref();
        let mut io = false;
        let retry = match accept.fd.get_ref() {
            None => None,
            Some(fd) => {
                if let Some(until) = accept.retry {
                    if let mode::Mode::Multishot { arm, .. } = accept.mode {
                        arm.progress()?;
                    }
                    Some(until)
                } else {
                    io = 'mode: {
                        match accept.mode {
                            mode::Mode::Multishot {
                                arm,
                                accepting: open,
                            } => {
                                if arm.is_live() {
                                    break 'mode arm.progress()?;
                                }
                                if !*open
                                    || this.owner.pool.slab.available() == capacity::Count::EMPTY
                                {
                                    break 'mode false;
                                }
                            }
                            mode::Mode::Oneshot(lanes) => {
                                if !lanes.accepting {
                                    break 'mode lanes.entries.progress()?;
                                }
                                if lanes.demand(this.owner.pool.slab.available()) == 0 {
                                    break 'mode lanes.entries.active() != 0;
                                }
                            }
                        }
                        Readiness::from(fd.driver()).progress()?
                    };
                    None
                }
            }
        };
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
                pump_send(this.as_mut(), token, result, turn.reborrow(), &mut *driver)
            }
            Selected::Accept(member) => {
                let done = member.into_slot();
                accept(this.as_mut(), done, turn.reborrow(), &mut *driver);
            }
            Selected::Tuning(member) => {
                if let Err(member) = tune(this.as_mut(), member, turn.reborrow(), &mut *driver) {
                    return ControlFlow::Break(member.dispatch());
                }
            }
            other => return ControlFlow::Break(other.dispatch()),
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
        this.accept.finish(finish);
        let listener::Owner { pool, writes, .. } = this.owner;
        if let Some(credits) =
            <<<<A::Wire as wire::Spec>::Receive as Policy<A::Wire>>::Reserve as Kind<A::Wire>>::Store<
                <A::Input as input::Mode<A::Wire>>::Storage,
            > as storage::raw::Mode>::credits::<()>(&pool.slab.storage.storage)
        {
            finish.credit().detach(credits);
        }
        if pool.slab.is_empty() {
            return;
        }
        for index in pool.slab.capacity() {
            let Some((mut resident, mut recv)) = tail::Slot::at(&mut pool.slab, *pool.keys, index)
            else {
                continue;
            };
            let key = recv.rearm.key();
            close::finish_recv::<ID, A::Wire, _, A::Input, ()>(
                &mut resident,
                &mut recv,
                &mut pool.runtime,
                finish,
            );
            let (output, queue) = pool.egress.lanes.bind_mut(key);
            credit::Lane::new(queue).cancel(finish.region_token());
            drop(output.send.descriptor.take());
            let (native, _) = finish.regions();
            while let Some(body) = queue.take_front(native) {
                writer::release_payload(
                    this.app.as_mut(),
                    key,
                    body,
                    handler::Disposition::Closed,
                    &writes.headers,
                );
            }
            let body = output.send.detach(writes);
            recv.rearm.remove();
            let mut backing = resident.entry.retire().into_uninit();
            // SAFETY: the withdrawn slot holds the initialized entry until this scope releases it.
            let types::Entry { control, state } =
                &mut **unsafe { backing.get_mut().assume_init_mut() };
            // SAFETY: native work is quiescent and the withdrawn entry owns its control fields.
            let send = unsafe { change::raw::release::<false, _, _>(control) };
            pool.pending.retire(key);
            drop(recv.storage);
            <<A::Wire as wire::Spec>::Receive as Policy<A::Wire>>::Reserve::release::<ID>(
                send,
                &mut pool.runtime,
            );
            writer::release(this.app.as_mut(), key, body, handler::Disposition::Closed);
            // SAFETY: the disjoint application state is initialized and has one remaining owner.
            unsafe { ptr::drop_in_place(state) };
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
