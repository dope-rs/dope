use std::{ops::ControlFlow, pin};

use dope_core::driver::{
    retained::{accept::Readiness, arm},
    route::{self, Identity},
    schedule,
};
use dope_net::link::egress::data;
use dope_runtime::executor;
use o3::{buffer::hold, depot::capacity};

use crate::{
    app::{dispatch, env},
    network::{
        listener,
        listener::{
            AcceptError, handler,
            runtime::{accept::mode, control},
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
        let header = o3::depot::arena::pool::Entry::value_ptr(self.slot.entry);
        // SAFETY: this sole header reservation retains the initialized prefix.
        unsafe {
            header.as_ref().bytes
                .get_unchecked(..self.len.transfer().widen().get())
                .assume_init_ref()
        }
    }
}

// SAFETY: the native owner retains this same header until release.
unsafe impl<'d> data::raw::Payload<'d> for Owned {
    type Position = ();
    type Cursor<'a> = &'a [u8] where Self: 'a;

    fn len(&self) -> usize {
        self.len.transfer().widen().get()
    }

    fn charge(&self) -> hold::Charge {
        hold::Charge::from_owner(self.len(), memory::WRITE_BUF_CAP)
    }

    fn resident_bytes(&self) -> usize { memory::WRITE_BUF_CAP }

    unsafe fn resume(&self, _: &mut Self::Position, offset: data::Offset) -> Self::Cursor<'_> {
        unsafe { self.as_slice().get_unchecked(offset.get()..) }
    }
}

/// Restricted access view for an installed listener application.
/// # Safety
/// The view cannot move or release retained storage, nor extend `Loan` to `'d`.
pub unsafe trait Control<'d, ID: Identity>: handler::Application<'d, ID> {
    type View<'step>
    where
        Self: 'step,
        'd: 'step;

    fn view<'step>(app: dispatch::raw::Loan<'step, 'd, Self>) -> Self::View<'step>
    where
        'd: 'step;
}

use dope_core::driver::schedule::Turn;

use crate::{
    app::dispatch::event,
    network::listener::{Listener, handler::Runtime},
};
// SAFETY: Control cannot move or release the listener or retained buffers.
unsafe impl<'watch, 'w, 'd: 'w, ID: Identity, A, E> dispatch::raw::Control<'d>
    for Listener<'watch, 'w, 'd, ID, A, E>
where
    A: handler::Application<'d, ID>,
    A: Runtime<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    type View<'step>
        = listener::Control<'step, 'watch, 'w, 'd, ID, A, E>
    where
        Self: 'step,
        'd: 'step;

    fn view<'step>(owner: dispatch::raw::Installed<'step, 'd, Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        listener::Control { inner: owner }
    }
}
// SAFETY: Listener owns accept, ingress, send, and deadline phases through finish.
unsafe impl<'watch, 'w, 'd: 'w, ID: Identity, A, E> dispatch::raw::Manifold<'d>
    for Listener<'watch, 'w, 'd, ID, A, E>
where
    A: handler::Application<'d, ID>,
    A: Runtime<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    type Route = ID;
    type Dispatch = event::Timed<dispatch::raw::Retained>;
    type Install = dispatch::raw::Omit;
    type Finish = Self;
    type Activate = dispatch::raw::Retained;
    type PrePark = dispatch::raw::Retained;
    type Shutdown = dispatch::raw::Retained;

    const COORDS: usize = 0;

    fn shutdown<'a, 'turn>(
        self: pin::Pin<&'a mut Self>,
        turn: Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::Shutdown>,
    ) -> pin::Pin<&'a mut Self> {
        let mut this = self;
        {
            let fields = this.as_mut().project();
            fields.schedule.shutdown();
            fields.accept.stop_accept(driver);
        }
        control::shutdown(this.as_mut(), turn, driver);
        this
    }
    unsafe fn pre_park<'a, 'turn>(
        self: pin::Pin<&'a mut Self>,
        turn: Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::PrePark>,
    ) -> pin::Pin<&'a mut Self> {
        use crate::network::listener::runtime::Phase;

        let mut this = self;
        control::admit(this.as_mut(), turn.reborrow(), driver);
        control::shutdown(this.as_mut(), turn.reborrow(), driver);
        let now = driver.driver_ref().clock().now();
        for _ in 0..Phase::COUNT {
            if turn.reborrow().maint().remaining() == 0 {
                return this;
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
                                    || fields.owner.pool.slab.available()
                                        == capacity::Count::EMPTY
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
                                let sent = arming.accept(driver, this.flights, fd);
                                let _ = work.into_parts();
                                if let arm::Submission::Failed(error) = sent {
                                    break 'accept Err(error);
                                }
                            }
                            mode::Mode::Oneshot(lanes) => {
                                if !ready {
                                    break 'accept Ok(());
                                }
                                let mut left =
                                    lanes.demand(fields.owner.pool.slab.available());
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
                                        arming.submit(driver, this.flights, fd)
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
                    <A as handler::Runtime<'w, 'd, ID>>::flush(this.as_mut(), turn.reborrow(), driver);
                }
                Phase::Credit => this
                    .as_ref()
                    .project_ref()
                    .owner
                    .pool.egress.lanes.pool.credit
                    .maintain(driver.region_token(), turn.reborrow().maint()),
                Phase::Dirty => phase::flush_dirty(this.as_mut(), turn.reborrow(), driver),
                Phase::Deadline => {
                    control::expire(this.as_mut(), now, turn.reborrow(), driver);
                }
            }
        }
        this
    }

    fn progress<const STOP: bool>(
        self: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = self.project_ref();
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
                                    || this.owner.pool.slab.available()
                                        == capacity::Count::EMPTY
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
}
// SAFETY: activation is bound to the listener's canonical installed route.
unsafe impl<'watch, 'w, 'd: 'w, ID: Identity, A, E> dispatch::raw::Activate<'d, ID>
    for Listener<'watch, 'w, 'd, ID, A, E>
where
    A: handler::Application<'d, ID>,
    A: Runtime<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    type Access = dispatch::raw::Retained;

    unsafe fn activate<'turn>(
        self: pin::Pin<&mut Self>,
        target: route::Target<'d, ID>,
        turn: Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::Access>,
    ) {
        // SAFETY: dispatch admitted this pinned listener and its canonical target together.
        unsafe { handler::raw::activate(self, target, turn, driver) }
    }
}
