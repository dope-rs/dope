use dope_core::dope_sys::io::reactor::event;
use dope_core::{
    dope_sys::io::reactor::{
        complete::flags::Flow,
        event::{Item, Kind, Report, kind},
    },
    driver::route::kind::Any,
};
use std::{
    cell::Cell,
    marker::PhantomData,
    mem::{self, ManuallyDrop},
    ops::ControlFlow,
    pin::Pin,
    ptr,
    rc::Rc,
};

use dope_core::{
    Errno,
    driver::{
        life::{self, finish},
        retained::flight,
        route, schedule,
        settings::{self, claim, errors},
    },
    executor,
    io::event::{Dispatch, Retained},
};
use dope_manifold::client::close;
use dope_test::harness::{
    observe::Trace,
    signals::{Gate, Progress as _},
};
use o3::alloc;

use crate::common::manifold::client::finish::close::members::DemandState;

#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Input,
    Eof,
    Failed(Errno),
    Closed(close::Reason),
}

pub struct State {
    pub(crate) error: Errno,
    pub(crate) queued: Gate,
    pub(crate) cancelled_flow: Cell<Option<Flow>>,
    pub(crate) events: Trace<Event, 4>,
}

#[pin_project::pin_project]
pub struct Host<'d, M> {
    #[pin]
    pub(crate) inner: M,
    pub(crate) state: Option<Rc<State>>,
    pub(crate) renewal: Option<Rc<DemandState>>,
    /// Identifies the injected completion retained by the executor for replay.
    pub(crate) pending: Option<route::Erased<'d, kind::Recv>>,
}

impl<'d, M> executor::raw::Layout<'d> for Host<'d, M>
where
    M: executor::raw::Layout<'d, Scope = PhantomData<route::KeyTag<0>>>,
{
    type Scope = M::Scope;
    type ParkPlan = M::ParkPlan;
}

// SAFETY: lifecycle operations keep the same pinned application, admitted routes,
// and native completion owners through replay and final reclamation.
unsafe impl<'d, M> executor::raw::App<'d> for Host<'d, M>
where
    M: executor::raw::App<'d, Scope = PhantomData<route::KeyTag<0>>>,
{
    const ROUTES: settings::Routes = M::ROUTES;
    const DISPATCH_ROUTES: settings::Routes = M::DISPATCH_ROUTES;
    const WAKE_ROUTES: settings::Routes = M::WAKE_ROUTES;
    const COORDS: usize = M::COORDS;
    const PARK: bool = M::PARK;

    fn census(app: Pin<&Self>, counts: &mut executor::raw::Census) -> Result<(), alloc::Overflow> {
        M::census(app.project_ref().inner, counts)
    }

    unsafe fn sweep<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        sweep: &mut schedule::raw::Sweep<
            'driver,
            'turn,
            'd,
            impl Report<Event = crate::common::Reported>,
        >,
    ) where
        'd: 'driver + 'turn,
    {
        // SAFETY: the unchanged projection is the owner admitted by this census.
        unsafe { M::sweep(app.project().inner, sweep) };
    }

    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        // SAFETY: the same pinned application retains its installation and turn.
        unsafe { M::park(app.project().inner, turn, &mut *driver) };
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        target: route::Erased<'d, Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        // SAFETY: this projection retains the same admitted wake route and owner.
        unsafe { M::activate(app.project().inner, target, turn, &mut *driver) }
    }

    fn admit(app: Pin<&Self>, needs: &mut claim::Needs) -> Result<(), errors::Claim> {
        M::admit(app.project_ref().inner, needs)
    }

    unsafe fn released(app: Pin<&mut Self>) {
        // SAFETY: external clients of this unchanged pinned application have ended.
        unsafe { M::released(app.project().inner) };
    }

    fn install(app: Pin<&mut Self>, install: life::Install<'_, 'd>) {
        M::install(app.project().inner, install);
    }

    fn has_receiver(app: Pin<&Self>, route: route::Route) -> bool {
        M::has_receiver(app.project_ref().inner, route)
    }

    fn shutdown(
        app: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        M::shutdown(app.project().inner, turn, &mut *driver);
    }

    fn finish(
        app: Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        M::finish(app.project().inner, install, finish);
    }

    fn progress<const STOP: bool>(
        app: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        M::progress::<STOP>(app.project_ref().inner, view, state)
    }

    fn dispatch<'event>(
        owner: Pin<&mut Self>,
        done: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let mut this = owner.project();
        let (done, vacant) = done.into_event().take();
        let mut selected = false;
        let kind = done.into_kind();
        if matches!(&kind, Kind::Connect(_))
            && let Some(demand) = this.renewal.take()
        {
            let pending = demand.pending.replace(None);
            let live = demand.live.replace(None);
            demand.needed.set(false);
            demand.withdrawn.set(false);
            assert_ne!(turn.maint().remaining(), 0, "native admission maintenance");
            {
                let _share = turn.reborrow().maint().share::<{ schedule::LIMIT }>();
                // SAFETY: the same pinned owner retains the undispatched native completion.
                unsafe { M::park(this.inner.as_mut(), turn.reborrow(), &mut *driver) };
            }
            assert!(
                demand.withdrawn.get(),
                "withdrawal is reconciled before native admission"
            );
            demand.needed.set(true);
            demand.pending.set(pending);
            demand.live.set(live);
        }
        let kind = match (kind, this.state.as_ref()) {
            (Kind::RecvCancelled(done), Some(state))
                if state.queued.hits() == 0 && this.pending.is_none() =>
            {
                state.cancelled_flow.set(Some(done.flow()));
                *this.pending = Some(done.token());
                selected = true;
                #[repr(C)]
                struct Entry<'d> {
                    target: route::Erased<'d, kind::Recv>,
                    item: Item<Errno>,
                }
                const {
                    assert!(
                        mem::size_of::<Entry<'d>>()
                            == mem::size_of::<event::Entry<flight::Complete<'d>, kind::Recv, Item<Errno>>>()
                    );
                    assert!(
                        mem::align_of::<Entry<'d>>()
                            == mem::align_of::<event::Entry<flight::Complete<'d>, kind::Recv, Item<Errno>>>()
                    );
                }
                let (target, flow, ()) = done.into_batch();
                let entry = ManuallyDrop::new(Entry {
                    target,
                    item: Item::new(flow, state.error),
                });
                // SAFETY: Entry retains the native target and flow in the canonical
                // repr(C) layout. The zero-sized class marker adds no storage.
                // ManuallyDrop transfers the initialized payload exactly once.
                Kind::RecvFailed(unsafe {
                    ptr::from_ref(&*entry)
                        .cast::<event::Entry<flight::Complete<'d>, kind::Recv, Item<Errno>>>()
                        .read()
                })
            }
            (Kind::RecvFailed(done), Some(state))
                if state.queued.hits() == 0
                    && done.flow() == Flow::Last
                    && *done.data() == state.error
                    && this
                        .pending
                        .is_some_and(|pending| pending.matches(done.token())) =>
            {
                selected = true;
                Kind::RecvFailed(done)
            }
            (kind, _) => kind,
        };
        const {
            assert!(
                mem::size_of::<Retained<'d, PhantomData<route::KeyTag<0>>>>()
                    == mem::size_of::<event::raw::Completion<'d, flight::Complete<'d>>>()
            );
            assert!(
                mem::align_of::<Retained<'d, PhantomData<route::KeyTag<0>>>>()
                    == mem::align_of::<event::raw::Completion<'d, flight::Complete<'d>>>()
            );
        }
        let event = ManuallyDrop::new(event::raw::Completion::from(kind));
        // SAFETY: the input's fixed KeyTag<0> scope is preserved. Both replacements
        // retain its native token and Flow; all other events remain unchanged.
        // Retained is repr(C) with Event first and only a PhantomData tail.
        // ManuallyDrop transfers that exact Event's destruction authority once.
        let done = unsafe {
            ptr::from_ref(&*event)
                .cast::<Retained<'d, PhantomData<route::KeyTag<0>>>>()
                .read()
        }
        .dispatch(vacant);
        let result = M::dispatch(this.inner, done, turn, &mut *driver);
        if selected
            && result.is_continue()
            && let Some(state) = this.state.as_ref()
        {
            this.pending.take();
            state.queued.hit();
        }
        result
    }
}
