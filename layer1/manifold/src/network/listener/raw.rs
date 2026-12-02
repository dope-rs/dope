use std::{ops::ControlFlow, pin};

use dope_core::{
    driver::{
        self, life,
        retained::{accept::Readiness, arm},
        route::Identity,
        schedule, settings,
    },
    executor, io,
};
use dope_net::link::egress::data;
use o3::{buffer::hold, depot::capacity};

use crate::{
    app::env,
    network::{
        listener,
        listener::{
            AcceptError, handler,
            runtime::{
                accept::{mode, phase as accept},
                control,
            },
            writer::{memory, memory::release::Lease, phase},
        },
    },
};

pub struct Owned {
    pub(in crate::network::listener) slot: Lease<memory::Header>,
    pub(in crate::network::listener) len: memory::NonZero,
}

impl Owned {
    fn as_slice(&self) -> &[u8] {
        let header = self.slot.entry.cast::<memory::Header>();
        // SAFETY: this sole header reservation retains the initialized prefix.
        unsafe {
            header
                .as_ref()
                .bytes
                .get_unchecked(..self.len.transfer().widen().get())
                .assume_init_ref()
        }
    }
}

// SAFETY: the native owner retains this same header until release.
unsafe impl<'d> data::raw::Payload<'d> for Owned {
    type Position = ();
    type Cursor<'a>
        = &'a [u8]
    where
        Self: 'a;

    fn len(&self) -> usize {
        self.len.transfer().widen().get()
    }

    fn charge(&self) -> hold::Charge {
        hold::Charge::from_owner(self.len(), memory::WRITE_BUF_CAP)
    }

    fn resident_bytes(&self) -> usize {
        memory::WRITE_BUF_CAP
    }

    unsafe fn resume(&self, _: &mut Self::Position, offset: data::Offset) -> Self::Cursor<'_> {
        unsafe { self.as_slice().get_unchecked(offset.get()..) }
    }
}

/// Restricted access view for an installed listener application.
/// # Safety
/// The view cannot move or release retained storage, nor extend the borrow to `'d`.
pub unsafe trait Control<'d, ID: Identity>: Sized {
    type View<'step>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(app: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step;
}

use dope_core::driver::schedule::Turn;

use crate::{
    app::receive::ingress::Ingress,
    network::{connection::pool::recv::input, listener::Listener},
};
// SAFETY: Control cannot move or release the listener or retained buffers.
unsafe impl<'watch, 'w, 'd: 'w, ID: Identity, A, E> dope_core::control::Control<'d>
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
// SAFETY: Listener owns accept, ingress, send, and deadline phases through finish.
impl<'watch, 'w, 'd: 'w, ID: Identity, A, E> executor::raw::Layout<'d>
    for Listener<'watch, 'w, 'd, ID, A, E>
where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    type Scope = std::marker::PhantomData<ID>;
    type ParkPlan = ();
}

// SAFETY: Listener retains accepts, receive, send and deadline owners through native quiescence.
unsafe impl<'watch, 'w, 'd: 'w, ID: Identity, A, E> executor::raw::App<'d>
    for Listener<'watch, 'w, 'd, ID, A, E>
where
    A: handler::Application<'w, 'd, ID>,
    A::Input: listener::runtime::policy::Input<A::Wire>,
    E: env::Spec<Wire = A::Wire>,
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn shutdown(
        mut app: pin::Pin<&mut Self>,
        turn: Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        {
            let fields = app.as_mut().project();
            fields.schedule.shutdown();
            fields.accept.stop_accept(&mut *driver);
        }
        control::shutdown(app, turn, &mut *driver);
    }

    unsafe fn park<'app, 'driver, 'turn>(
        mut this: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        use crate::network::listener::runtime::Phase;

        control::admit(this.as_mut(), turn.reborrow(), driver);
        control::shutdown(this.as_mut(), turn.reborrow(), driver);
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
                                for _ in 0..lanes.entries.len() {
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
                    control::expire(this.as_mut(), now, turn.reborrow(), driver);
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
        if !this.owner.pool.pending_empty()
            || this.owner.pool.slab.pending() != 0
            || crate::network::wire::open::Runtime::is_ready(&this.owner.pool.runtime)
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
                            mode::Mode::Multishot { arm, accepting } => {
                                if arm.is_live() {
                                    break 'mode arm.progress()?;
                                }
                                if !*accepting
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
        event: executor::raw::Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        use io::event::Selected;

        match event.select() {
            Selected::RecvData(member) => {
                <Self as Ingress<'d, ID, (<A::Input as input::Mode<A::Wire>>::Kind, ())>>::data(
                    this.as_mut(),
                    member,
                    turn.reborrow(),
                    &mut *driver,
                )?;
            }
            Selected::RecvEof(member) => Self::receive_control::<true, _, _>(
                this.as_mut(),
                member,
                turn.reborrow(),
                &mut *driver,
            ),
            Selected::RecvCancelled(member) => Self::receive_control::<false, _, _>(
                this.as_mut(),
                member,
                turn.reborrow(),
                &mut *driver,
            ),
            Selected::RecvExhausted(member) => Self::receive_control::<false, _, _>(
                this.as_mut(),
                member,
                turn.reborrow(),
                &mut *driver,
            ),
            Selected::RecvStarved(member) => Self::receive_control::<false, _, _>(
                this.as_mut(),
                member,
                turn.reborrow(),
                &mut *driver,
            ),
            Selected::RecvFailed(member) => Self::receive_control::<false, _, _>(
                this.as_mut(),
                member,
                turn.reborrow(),
                &mut *driver,
            ),
            Selected::Send(member) => {
                use super::writer::phase::send::pump_send;

                let (done, _) = member.take_routed();
                pump_send(this.as_mut(), done, turn.reborrow(), &mut *driver)
            }
            Selected::Accept(member) => {
                let done = member.into_occupied();
                accept::accept(this.as_mut(), done, turn.reborrow(), &mut *driver);
            }
            Selected::Tuning(member) => {
                if let Err(member) =
                    accept::tune(this.as_mut(), member, turn.reborrow(), &mut *driver)
                {
                    return ControlFlow::Break(member.into_dispatch());
                }
            }
            other => return ControlFlow::Break(other.into_dispatch()),
        }
        Self::flush(this.as_mut(), turn.reborrow(), &mut *driver);
        phase::flush_dirty(this, turn.reborrow(), &mut *driver);
        ControlFlow::Continue(())
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        let mut this = app.project();
        this.accept.finish(finish);
        this.owner.finish(this.app.as_mut(), finish);
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        target: driver::route::Erased<'d, driver::route::kind::Any>,
        turn: Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        let target = driver
            .driver_ref()
            .targets::<ID>()
            .bind(target.slot(), target.epoch());
        // SAFETY: the activation retains this exact installed listener and its route.
        unsafe { handler::raw::activate(app, target, turn, &mut *driver) };
        true
    }
}
