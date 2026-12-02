use std::{cell::Cell, marker::PhantomData, mem::MaybeUninit, net, ops::ControlFlow, pin::Pin};

use dope_core::{
    dope_sys::io::socket::msg::{Header, Iovec},
    driver::{
        self, life,
        retained::{flight, raw::Admission},
        route::{KeyTag, kind},
        schedule, settings,
    },
    executor::raw,
    io::{
        self,
        event::net::send,
        event::{Kind, Retained, Selected},
        fd::handles,
        socket::{self, msg},
    },
};
use dope_test::harness::signals::Gate;
use o3::{buffer::bytes::bounded, mem::slot};

use super::handler::Handler;

pub struct Backing<'a> {
    drops: &'a Cell<u32>,
    header: MaybeUninit<Header>,
    iovecs: MaybeUninit<[Iovec; 1]>,
    addr: socket::Inet,
    payload: MaybeUninit<bounded::Value<[u8; 1]>>,
}

impl Drop for Backing<'_> {
    fn drop(&mut self) {
        self.drops.set(self.drops.get() + 1);
    }
}

#[pin_project::pin_project]
pub struct Observed<'a, 'd> {
    #[pin]
    pub(crate) endpoint: Handler<'a, 'd>,
    pub(crate) socket: handles::Datagram<'d>,
    pub(crate) flights: flight::Slots<'d, KeyTag<0, kind::Send>>,
    pub(crate) retained: flight::Retained<'d, KeyTag<0, kind::Send>, Backing<'a>>,
    pub(crate) addr: net::SocketAddr,
    pub(crate) drops: &'a Cell<u32>,
    pub(crate) settled: &'a Gate,
    pub(crate) held: Option<send::Owned<'d>>,
    pub(crate) shutdown: Option<flight::Flight<'d, kind::Send>>,
    pub(crate) completed: Option<Retained<'d, PhantomData<KeyTag<0>>>>,
    pub(crate) rejected: &'a Cell<Option<bool>>,
}

impl<'d> raw::Layout<'d> for Observed<'_, 'd> {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: only terminal completions are retained outside the unchanged pinned socket.
unsafe impl<'d> dope_core::topology::lending::raw::Resume<'d> for Observed<'_, 'd> {}

// SAFETY: both installed owners remain fixed; native quiescence precedes reclamation.
unsafe impl<'d> raw::App<'d> for Observed<'_, 'd> {
    const ROUTES: settings::Routes = Handler::ROUTES;
    const WAKE_ROUTES: settings::Routes = Handler::WAKE_ROUTES;
    const PARK: bool = true;

    unsafe fn park<'app, 'driver, 'turn>(
        owner: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        // SAFETY: projection retains the exact installed endpoint and its storage.
        unsafe { Handler::park(owner.project().endpoint, turn, &mut *driver) };
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        owner: Pin<&'app mut Self>,
        target: driver::route::Erased<'d, driver::route::kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        // SAFETY: projection preserves the installed endpoint's activation authority.
        unsafe { Handler::activate(owner.project().endpoint, target, turn, &mut *driver) }
    }

    fn shutdown(
        owner: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        Handler::shutdown(owner.project().endpoint, turn, &mut *driver);
    }

    fn progress<const STOP: bool>(
        owner: Pin<&Self>,
        view: raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        Handler::progress::<STOP>(owner.project_ref().endpoint, view, state)
    }

    fn finish(
        owner: Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        proof: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        let this = owner.project();
        Handler::finish(this.endpoint, install, proof);
        assert_eq!(this.drops.get(), 0);
        for backing in this.retained.finish(proof) {
            drop(backing);
        }
        assert_eq!(this.drops.get(), 1);
        assert!(
            this.retained.front().is_err(),
            "held completion retains its slot"
        );
        drop(this.held.take());
        assert!(
            this.retained.front().is_ok(),
            "last completion releases its slot"
        );
        assert_eq!(this.drops.get(), 1);
    }

    fn dispatch<'event>(
        owner: Pin<&mut Self>,
        event: raw::Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<raw::Dispatch<'event, 'd, Self::Scope>> {
        let mut this = owner.project();
        if matches!(event.as_ref(), Kind::SendOwned(_))
            && (this.completed.is_some() || this.rejected.get().is_some())
        {
            let event = match Handler::dispatch(this.endpoint.as_mut(), event, turn, &mut *driver) {
                ControlFlow::Continue(()) => return ControlFlow::Continue(()),
                ControlFlow::Break(event) => event,
            };
            return match event.select() {
                Selected::SendOwned(member) => {
                    assert!(this.held.is_none());
                    let (done, _) = member.take();
                    *this.held = Some(done);
                    this.settled.hit();
                    ControlFlow::Continue(())
                }
                other => ControlFlow::Break(other.into_dispatch()),
            };
        }
        if this.rejected.get().is_some()
            || !matches!(event.as_ref(), Kind::Send(_) | Kind::SendOwned(_))
        {
            return Handler::dispatch(this.endpoint, event, turn, &mut *driver);
        }
        let member = match event.select() {
            Selected::SendOwned(member) => {
                let original = std::ptr::from_ref(member.get());
                let target = member.operation();
                let Ok(mut front) = this.retained.front() else {
                    return ControlFlow::Break(member.into_dispatch());
                };
                let Ok(admission) = Admission::try_new(driver.context()) else {
                    return ControlFlow::Break(member.into_dispatch());
                };
                let backing = front.as_mut_ptr();
                // SAFETY: this front exclusively owns the uninitialized fixture B.
                let mut owned = unsafe {
                    std::ptr::addr_of_mut!((*backing).drops).write(*this.drops);
                    std::ptr::addr_of_mut!((*backing).header).write(MaybeUninit::uninit());
                    std::ptr::addr_of_mut!((*backing).iovecs).write(MaybeUninit::uninit());
                    socket::Inet::from_std(
                        this.addr,
                        &mut *std::ptr::addr_of_mut!((*backing).addr)
                            .cast::<MaybeUninit<socket::Inet>>(),
                    );
                    std::ptr::addr_of_mut!((*backing).payload).write(MaybeUninit::uninit());
                    front.occupy(target)
                };
                let echo = owned.echo();
                let Backing {
                    header,
                    iovecs,
                    addr,
                    payload,
                    ..
                } = owned.get_mut().backing();
                let mut builder = msg::Builder::new(header);
                builder.name(addr);
                let message = builder.finish(iovecs, payload.write(bounded::Value::new([1])));
                // SAFETY: this installed owner retains the descriptor and original
                // typed cell's complete message graph through completion and Finish.
                unsafe { admission.send_msg(this.socket, message, echo) };
                let _ = owned.into_uninit();
                let member = match this.retained.complete(member) {
                    Err(member) => member,
                    Ok(backing) => {
                        drop(backing);
                        return ControlFlow::Continue(());
                    }
                };
                assert_eq!(std::ptr::from_ref(member.get()), original);
                let (done, _) = member.into_dispatch().retain();
                *this.shutdown = Some(
                    this.flights
                        .shutdown(driver.context(), this.socket, (&target).into())
                        .expect("shutdown submission"),
                );
                *this.completed = Some(done);
                return ControlFlow::Continue(());
            }
            Selected::Send(member) => member,
            other => return ControlFlow::Break(other.into_dispatch()),
        };
        let Some(completed) = this.completed.take() else {
            return ControlFlow::Break(member.into_dispatch());
        };
        let shutdown = this.shutdown.take().expect("submitted shutdown");
        assert!(
            shutdown.matches(member.get().token()),
            "terminal shutdown completion"
        );
        let (done, vacant) = member.into_dispatch().retain();
        let mut output = MaybeUninit::uninit();
        let result = Handler::dispatch(
            this.endpoint.as_mut(),
            done.dispatch(slot::raw::Vacant::new(&mut output)),
            turn,
            &mut *driver,
        );
        this.rejected.set(Some(result.is_break()));
        drop(result);
        drop(shutdown);
        Handler::dispatch(
            this.endpoint,
            completed.dispatch(vacant),
            turn,
            &mut *driver,
        )
    }
}
