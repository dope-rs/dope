mod fields;
pub(super) use fields::Fields;
mod readable;
use crate::{
    app::{creation, env},
    network::listener::{
        self, handler,
        native::{self, Fixed, Ordinary},
        runtime::accept::{self, mode, open, sealed},
    },
};
use dope_core::{
    Backend, Errno,
    dope_sys::io::{
        reactor::{
            complete::flags::Flow,
            event::{Report, kind},
        },
        socket::accept::Source as _,
    },
    driver::{
        self,
        life::{self, finish},
        retained::{arm, flight},
        route::{
            self, Identity, indices,
            table::{self, conn::Capacity},
        },
        schedule::{self, Turn, ready::wake::stream},
    },
    io::{
        event::{Dispatch, Selected},
        fd::handles::Descriptor,
        socket::{self, option},
    },
};
use o3::{
    alloc,
    base::num::Epoch,
    depot::capacity::{self, Count},
};
use std::{marker::PhantomData, ops::ControlFlow, pin::Pin};

type Bound<'d> = (Descriptor<'d>, Option<option::Plan>);
pub trait Control<'d, Tag: route::Tag> {
    fn is_stopped(&self) -> bool;
    fn is_active(&self) -> bool;
    fn stop(&mut self, driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>);
    fn multishot(&mut self) -> Option<&mut arm::State<'d, Tag>>;
    fn finish(&mut self, finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>);
    fn progress(
        &self,
        room: Count,
        retry: bool,
        driver: driver::Reference<'d>,
    ) -> ControlFlow<(), bool>;
}

type Prepared<S, T> = Result<(S, flight::Need<T>), alloc::Error>;

pub trait Source: Sized {
    type Reservation<'d, ID: Identity>: Copy;
    type Listener<'d, ID: Identity>;
    type Route<ID: Identity>: route::Tag;
    type State<'d, ID: Identity>: Control<'d, Self::Route<ID>>;

    fn reserve<'d, ID: Identity>(
        driver: driver::Reference<'d>,
    ) -> Result<(Self::Reservation<'d, ID>, usize), creation::Error>;

    fn prepare<'d, ID: Identity>(
        driver: driver::Reference<'d>,
        capacity: Capacity,
        peer: bool,
    ) -> Prepared<Self::State<'d, ID>, Self::Route<ID>>;

    /// # Safety
    /// The installed listener and its lanes remain pinned through native retirement.
    unsafe fn park<'w, 'd: 'w, ID, A, E>(
        root: Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        ID: Identity + 'd,
        Self: native::Policy,
        A: handler::Application<'w, 'd, ID, Native = Self>,
        E: env::Spec<Wire = A::Wire>;

    fn event<'e, 'w, 'd: 'w, ID, A, E>(
        root: Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
        event: Selected<'e, 'd, PhantomData<ID>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<Dispatch<'e, 'd, PhantomData<ID>>>
    where
        ID: Identity + 'd,
        Self: native::Policy,
        A: handler::Application<'w, 'd, ID, Native = Self>,
        E: env::Spec<Wire = A::Wire>;

    fn close<'d, ID: Identity>(listener: Self::Listener<'d, ID>) -> Option<dope_core::Errno>;
}

const MAX_ONESHOT_LANES: usize = {
    let native = Backend::MAX_IN_FLIGHT.get();
    if native < schedule::LIMIT {
        native
    } else {
        schedule::LIMIT
    }
};
const _: () = assert!(MAX_ONESHOT_LANES <= u16::MAX as usize);

impl Source for Fixed {
    type Reservation<'d, ID: Identity> = ();
    type Listener<'d, ID: Identity> = Bound<'d>;
    type Route<ID: Identity> = <ID as route::Materialize<kind::Accept>>::With;
    type State<'d, ID: Identity> = mode::Mode<'d, ID>;

    fn reserve<'d, ID: Identity>(
        driver: driver::Reference<'d>,
    ) -> Result<((), usize), creation::Error> {
        Ok(((), driver.accept_cap().count().get()))
    }

    fn prepare<'d, ID: Identity>(
        driver: driver::Reference<'d>,
        capacity: Capacity,
        peer: bool,
    ) -> Prepared<Self::State<'d, ID>, Self::Route<ID>> {
        let total = table::Capacity::from(capacity);
        let edge = indices::Edge::from(capacity);
        let routes = driver.targets::<Self::Route<ID>>();
        if peer {
            let cap = total.count().get().min(MAX_ONESHOT_LANES) as u16;
            Ok((
                mode::Mode::try_oneshot(routes, edge, cap)?,
                flight::Need::new(flight::Capacity::capped::<MAX_ONESHOT_LANES>(total)),
            ))
        } else {
            Ok((
                mode::Mode::multishot(routes, edge),
                flight::Need::new(flight::Capacity::fixed::<1>()),
            ))
        }
    }

    unsafe fn park<'w, 'd: 'w, ID, A, E>(
        mut this: Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
        turn: Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        ID: Identity + 'd,
        A: handler::Application<'w, 'd, ID, Native = Self>,
        E: env::Spec<Wire = A::Wire>,
    {
        let work = turn.reborrow().maint();
        let sent = 'accept: {
            let mut fields = this.as_mut().project();
            if fields.accept.mode.is_stopped() {
                let runnable = match &fields.accept.as_ref().get_ref().mode {
                    mode::Mode::Multishot { arm, .. } => arm.progress().is_break(),
                    mode::Mode::Oneshot(lanes) => lanes.entries.progress().is_break(),
                };
                if runnable && let Some(_permit) = work.permit() {
                    fields.accept.stop_accept(driver);
                }
                break 'accept Ok(());
            }
            let ready = fields.accept.as_mut().is_due(driver.driver_ref().clock());
            let this = fields.accept.project();
            let Some((fd, _)) = this.fd.as_ref() else {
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
                    if !ready || fields.owner.pool.slab.available() == capacity::Count::EMPTY {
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
                        let admitted = unsafe { arming.submit(driver.context(), this.flights, fd) };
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
            accept::submit_failed(this, error, driver);
        }
    }

    fn event<'e, 'w, 'd: 'w, ID, A, E>(
        this: Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
        event: Selected<'e, 'd, PhantomData<ID>>,
        turn: Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<Dispatch<'e, 'd, PhantomData<ID>>>
    where
        ID: Identity + 'd,
        A: handler::Application<'w, 'd, ID, Native = Self>,
        E: env::Spec<Wire = A::Wire>,
    {
        match event {
            Selected::Accept(member) => sealed::accept(this, member.into_slot(), turn, driver),
            Selected::Tuning(member) => {
                if let Err(member) = open::tune(this, member, turn, driver) {
                    return ControlFlow::Break(member.dispatch());
                }
            }
            other => return ControlFlow::Break(other.dispatch()),
        }
        ControlFlow::Continue(())
    }

    fn close<'d, ID: Identity>(listener: Bound<'d>) -> Option<dope_core::Errno> {
        drop(listener);
        None
    }
}

impl Source for Ordinary {
    type Reservation<'d, ID: Identity> = stream::Range<'d, ID>;
    type Listener<'d, ID: Identity> = socket::raw::Listener<'d, ID>;
    type Route<ID: Identity> = <ID as route::Materialize<kind::Poll>>::With;
    type State<'d, ID: Identity> = readable::State<'d, ID>;

    fn reserve<'d, ID: Identity>(
        driver: driver::Reference<'d>,
    ) -> Result<(stream::Range<'d, ID>, usize), creation::Error> {
        let range = stream::Range::get(driver).map_err(creation::Error::Stream)?;
        Ok((range, range.count()))
    }
    fn prepare<'d, ID: Identity>(
        driver: driver::Reference<'d>,
        capacity: Capacity,
        peer: bool,
    ) -> Prepared<Self::State<'d, ID>, Self::Route<ID>> {
        let target = driver
            .targets()
            .bind(indices::Edge::from(capacity).slot(), Epoch::INITIAL);
        Ok((
            readable::State {
                poll: arm::State::new(target),
                phase: readable::Phase::Poll,
                peer,
            },
            flight::Need::new(flight::Capacity::fixed::<1>()),
        ))
    }
    unsafe fn park<'w, 'd: 'w, ID, A, E>(
        mut root: Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        ID: Identity + 'd,
        A: handler::Application<'w, 'd, ID, Native = Self>,
        E: env::Spec<Wire = A::Wire>,
    {
        let mut fields = root.as_mut().project();
        if fields.accept.mode.is_stopped() {
            if fields.accept.mode.poll.progress().is_break()
                && turn.reborrow().maint().permit().is_some()
            {
                fields.accept.stop_accept(driver);
            }
            return;
        }
        if fields.owner.pool.slab.available() == Count::EMPTY
            || !fields.accept.as_mut().is_due(driver.driver_ref().clock())
        {
            return;
        }
        let this = fields.accept.project();
        if matches!(this.mode.phase, readable::Phase::Readable) {
            readable::drain(root, turn, driver);
        } else if let Some(source) = this.fd.as_ref()
            && let Some(work) = turn.reborrow().maint().lease()
            && let Some(poll) = this.mode.poll.begin()
        {
            // SAFETY: stop and Finish retain the listener through the poll's native terminal event.
            let result = unsafe { source.arm(driver.context(), this.flights, poll) };
            let _ = work.into_parts();
            if let arm::Submission::Failed(error) = result {
                accept::submit_failed(root, error, driver);
            }
        }
    }
    fn event<'e, 'w, 'd: 'w, ID, A, E>(
        mut root: Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
        event: Selected<'e, 'd, PhantomData<ID>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<Dispatch<'e, 'd, PhantomData<ID>>>
    where
        ID: Identity + 'd,
        A: handler::Application<'w, 'd, ID, Native = Self>,
        E: env::Spec<Wire = A::Wire>,
    {
        let Selected::Poll(member) = event else {
            return ControlFlow::Break(event.dispatch());
        };
        let fields = root.as_mut().project();
        let mut accept = fields.accept;
        let this = accept.as_mut().project();
        let done = member.get();
        let result = this.mode.poll.complete(done.token(), Flow::Last);
        if matches!(result, arm::Disposition::Discard) {
            return ControlFlow::Break(member.dispatch());
        }
        match (result, done.outcome()) {
            (arm::Disposition::Retiring, Ok(_)) => accept.retire(driver),
            (arm::Disposition::Retiring, Err(error)) if error.is_canceled() => {
                accept.retire(driver)
            }
            (_, Err(error)) => {
                accept.as_mut().retire(driver);
                accept.failed(listener::AcceptError::Poll(error));
                root.seal(driver);
            }
            (_, Ok(_)) => {
                this.mode.phase = readable::Phase::Readable;
                readable::drain(root, turn, driver);
            }
        }
        ControlFlow::Continue(())
    }
    fn close<'d, ID: Identity>(listener: socket::raw::Listener<'d, ID>) -> Option<Errno> {
        listener.close().err()
    }
}
