mod arms;
use arms::Arm;
pub(in crate::network::listener) use arms::Complete;
mod readable;
use crate::{
    app::creation,
    network::listener::{
        self, handler,
        native::{self, Fixed, Ordinary},
        runtime::accept::{self, capture::Capture, open, sealed::installs},
        sealed, topology,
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
use o3::{alloc, base::num::Epoch, depot::capacity::Count};
pub(super) use readable::Readable;
pub(in crate::network::listener) use readable::{NoPeer, Scratch};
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

type Prepared<S, T, B> = Result<(S, flight::Need<T, 1, B>), alloc::Error>;

type Plan<'d, ID, C, N> = Prepared<
    <N as Source>::State<'d, ID, C>,
    <N as Source>::Route<ID>,
    <N as Source>::Output<'d, C>,
>;

pub trait Source: Sized {
    type Reservation<'d, ID: Identity>: Copy;
    type Listener<'d, ID: Identity>;
    type Route<ID: Identity>: route::Tag;
    type Output<'d, C: Capture>: Copy + 'd;
    type State<'d, ID: Identity, C: Capture>: Control<'d, Self::Route<ID>>;

    fn reserve<'d, ID: Identity>(
        driver: driver::Reference<'d>,
    ) -> Result<(Self::Reservation<'d, ID>, usize), creation::Error>;

    fn prepare<'d, ID: Identity, C: Capture>(
        driver: driver::Reference<'d>,
        capacity: Capacity,
        select: C::Select,
    ) -> Plan<'d, ID, C, Self>;

    fn park<'w, 'd: 'w, P: topology::Spec<'w, 'd>>(
        park: sealed::Dispatch<'_, listener::Listener<'_, 'w, 'd, P>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        Self: native::Policy,
        P::App: handler::Application<'w, 'd, P::Id, Native = Self>;

    fn event<'e, 'w, 'd: 'w, P: topology::Spec<'w, 'd>>(
        root: Pin<&mut listener::Listener<'_, 'w, 'd, P>>,
        event: Selected<'e, 'd, PhantomData<P::Id>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<Dispatch<'e, 'd, PhantomData<P::Id>>>
    where
        Self: native::Policy,
        P::App: handler::Application<'w, 'd, P::Id, Native = Self>;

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
    type Output<'d, C: Capture> = C::Output<'d>;
    type State<'d, ID: Identity, C: Capture> = C::Fixed<'d, ID>;

    fn reserve<'d, ID: Identity>(
        driver: driver::Reference<'d>,
    ) -> Result<((), usize), creation::Error> {
        Ok(((), driver.accept_cap().count().get()))
    }

    fn prepare<'d, ID: Identity, C: Capture>(
        driver: driver::Reference<'d>,
        capacity: Capacity,
        select: C::Select,
    ) -> Plan<'d, ID, C, Self> {
        <C::Fixed<'d, ID> as Arm<'d, ID, C::Output<'d>>>::prepare(
            driver.targets::<Self::Route<ID>>(),
            indices::Edge::from(capacity),
            table::Capacity::from(capacity),
            select,
        )
    }

    fn park<'w, 'd: 'w, P: topology::Spec<'w, 'd>>(
        park: sealed::Dispatch<'_, listener::Listener<'_, 'w, 'd, P>>,
        turn: Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        P::App: handler::Application<'w, 'd, P::Id, Native = Self>,
    {
        let mut this = park.into_inner();
        let work = turn.reborrow().maint();
        let sent = 'accept: {
            let mut fields = this.as_mut().project();
            if fields.accept.mode.is_stopped() {
                if fields.accept.mode.retiring().is_break()
                    && let Some(_permit) = work.permit()
                {
                    fields.accept.stop_accept(driver);
                }
                break 'accept Ok(());
            }
            let ready = fields.accept.as_mut().is_due(driver.driver_ref().clock());
            let this = fields.accept.project();
            let Some((fd, _)) = this.fd.as_ref() else {
                break 'accept Ok(());
            };
            let room = fields.owner.pool.slab.available();
            let loan = arms::Installed(this.mode, fd);
            <_ as Arm<'d, P::Id, _>>::submit(loan, ready, room, this.flights, work, driver)
        };
        if let Err(error) = sent {
            accept::submit_failed(this, error, driver);
        }
    }

    fn event<'e, 'w, 'd: 'w, P: topology::Spec<'w, 'd>>(
        this: Pin<&mut listener::Listener<'_, 'w, 'd, P>>,
        event: Selected<'e, 'd, PhantomData<P::Id>>,
        turn: Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<Dispatch<'e, 'd, PhantomData<P::Id>>>
    where
        P::App: handler::Application<'w, 'd, P::Id, Native = Self>,
    {
        match event {
            Selected::Accept(member) => {
                if let Err(never) = installs::install(this, member.into_slot(), turn, driver) {
                    match never {}
                }
            }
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
    type Output<'d, C: Capture> = ();
    type State<'d, ID: Identity, C: Capture> = Readable<'d, ID, C::Select>;

    fn reserve<'d, ID: Identity>(
        driver: driver::Reference<'d>,
    ) -> Result<(stream::Range<'d, ID>, usize), creation::Error> {
        let range = stream::Range::get(driver).map_err(creation::Error::Stream)?;
        Ok((range, range.count()))
    }
    fn prepare<'d, ID: Identity, C: Capture>(
        driver: driver::Reference<'d>,
        capacity: Capacity,
        peer: C::Select,
    ) -> Plan<'d, ID, C, Self> {
        let target = driver
            .targets()
            .bind(indices::Edge::from(capacity).slot(), Epoch::INITIAL);
        Ok((
            Readable {
                poll: arm::State::new(target),
                phase: readable::Phase::Poll,
                peer,
            },
            flight::Need::new(flight::Capacity::fixed::<1>()),
        ))
    }
    fn park<'w, 'd: 'w, P: topology::Spec<'w, 'd>>(
        park: sealed::Dispatch<'_, listener::Listener<'_, 'w, 'd, P>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        P::App: handler::Application<'w, 'd, P::Id, Native = Self>,
    {
        let mut root = park.into_inner();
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
            readable::batch(root, turn, driver);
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
    fn event<'e, 'w, 'd: 'w, P: topology::Spec<'w, 'd>>(
        mut root: Pin<&mut listener::Listener<'_, 'w, 'd, P>>,
        event: Selected<'e, 'd, PhantomData<P::Id>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<Dispatch<'e, 'd, PhantomData<P::Id>>>
    where
        P::App: handler::Application<'w, 'd, P::Id, Native = Self>,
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
        match (result, *done.outcome()) {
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
                readable::batch(root, turn, driver);
            }
        }
        ControlFlow::Continue(())
    }
    fn close<'d, ID: Identity>(listener: socket::raw::Listener<'d, ID>) -> Option<Errno> {
        listener.close().err()
    }
}
