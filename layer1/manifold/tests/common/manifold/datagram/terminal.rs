use dope_core::io::event::Dispatch;
use dope_core::{
    dope_sys::io::reactor::event::{Kind, Report, kind},
    driver::route::kind::Any,
    io::event::net::Owned,
};
use std::{
    cell::Cell,
    marker::PhantomData,
    mem::{self, MaybeUninit},
    net,
    ops::ControlFlow,
    pin::Pin,
    ptr,
};

use dope_core::{
    dope_sys::io::socket::msg::{Header, Iovec},
    driver::{
        life::{self, finish},
        result::SubmitError,
        retained::{self, flight},
        route::{self, KeyTag},
        schedule, settings,
    },
    executor,
    io::{
        event::{Retained, Selected},
        fd::handles,
        socket::{self, msg},
    },
    topology::lending,
};
use dope_test::harness::signals::Gate;
use o3::{buffer::bytes::bounded, mem::slot};

use crate::common::manifold::datagram::handler::Handler;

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

pub enum Stage<'a, 'd> {
    Prepare {
        addr: net::SocketAddr,
        drops: &'a Cell<u32>,
    },
    Shutdown {
        flight: flight::Flight<'d, kind::Send>,
        saved: Retained<'d, PhantomData<KeyTag<0>>>,
    },
    Drain,
}

#[pin_project::pin_project]
pub struct Observed<'a, 'd> {
    #[pin]
    pub(crate) endpoint: Handler<'a, 'd>,
    pub(crate) socket: handles::Datagram<'d>,
    pub(crate) flights: flight::raw::Slots<'d, KeyTag<0, kind::Send>>,
    pub(crate) retained: flight::raw::Backing<'d, KeyTag<0, kind::Send>, Backing<'a>>,
    pub(crate) stage: Stage<'a, 'd>,
    pub(crate) settled: &'a Gate,
    pub(crate) held: Option<Owned<'d>>,
    pub(crate) rejected: &'a Cell<Option<Result<bool, SubmitError>>>,
}

impl<'d> executor::raw::Layout<'d> for Observed<'_, 'd> {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: only terminal completions are retained outside the unchanged pinned socket.
unsafe impl<'d> lending::raw::Resume<'d> for Observed<'_, 'd> {}

// SAFETY: both installed owners remain fixed; native quiescence precedes reclamation.
unsafe impl<'d> executor::raw::App<'d> for Observed<'_, 'd> {
    const ROUTES: settings::Routes = Handler::<0>::ROUTES;
    const WAKE_ROUTES: settings::Routes = Handler::<0>::WAKE_ROUTES;
    const PARK: bool = true;

    unsafe fn park<'app, 'driver, 'turn>(
        owner: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        // SAFETY: projection retains the exact installed endpoint and its storage.
        unsafe { Handler::park(owner.project().endpoint, turn, &mut *driver) };
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        owner: Pin<&'app mut Self>,
        target: route::Erased<'d, Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        // SAFETY: projection preserves the installed endpoint's activation authority.
        unsafe { Handler::activate(owner.project().endpoint, target, turn, &mut *driver) }
    }

    fn shutdown(
        owner: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        Handler::shutdown(owner.project().endpoint, turn, &mut *driver);
    }

    fn progress<const STOP: bool>(
        owner: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        Handler::progress::<STOP>(owner.project_ref().endpoint, view, state)
    }

    fn finish(
        owner: Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        proof: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        let this = owner.project();
        Handler::finish(this.endpoint, install, proof);
        for mut backing in this.retained.finish(proof) {
            let drops = backing.get_mut().backing().drops;
            assert_eq!(drops.get(), 0);
            drop(backing);
            assert_eq!(drops.get(), 1);
        }
        if let Some(held) = this.held.take() {
            assert!(
                this.retained.front().is_err(),
                "held completion retains its slot"
            );
            drop(held);
            assert!(
                this.retained.front().is_ok(),
                "last completion releases its slot"
            );
        }
    }

    fn dispatch<'event>(
        owner: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let mut this = owner.project();
        if matches!(event.as_ref(), Kind::SendOwned(_))
            && (!matches!(this.stage, Stage::Prepare { .. }) || this.rejected.get().is_some())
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
                other => ControlFlow::Break(other.dispatch()),
            };
        }
        if this.rejected.get().is_some()
            || !matches!(event.as_ref(), Kind::Send(_) | Kind::SendOwned(_))
        {
            return Handler::dispatch(this.endpoint, event, turn, &mut *driver);
        }
        let member = match event.select() {
            Selected::SendOwned(mut member) => {
                let original = ptr::from_ref(member.get());
                let target = member.operation();
                let (addr, drops) = match this.stage {
                    Stage::Prepare { addr, drops } => (*addr, *drops),
                    _ => return ControlFlow::Break(member.dispatch()),
                };
                let error = 'prepare: {
                    let mut front = match this.retained.front() {
                        Ok(front) => front,
                        Err(error) => break 'prepare SubmitError::from(error),
                    };
                    let native = match retained::raw::Admission::try_new(driver.context()) {
                        Ok(native) => native,
                        Err(error) => break 'prepare SubmitError::from(error),
                    };
                    // SAFETY: this front exclusively owns the uninitialized fixture B.
                    let mut owned = unsafe {
                        front.as_mut_ptr().write(Backing {
                            drops,
                            header: MaybeUninit::uninit(),
                            iovecs: MaybeUninit::uninit(),
                            addr: socket::Inet::from(&addr),
                            payload: MaybeUninit::uninit(),
                        });
                        front.occupy(target)
                    };
                    *this.stage = Stage::Drain;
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
                    unsafe { native.send_msg(this.socket, message, echo) };
                    let _ = owned.into_uninit();
                    member = match this.retained.complete(member) {
                        Err(member) => member,
                        Ok(backing) => {
                            drop(backing);
                            this.rejected.set(Some(Ok(false)));
                            return ControlFlow::Continue(());
                        }
                    };
                    assert_eq!(ptr::from_ref(member.get()), original);
                    // SAFETY: the installed endpoint owns the socket through shutdown completion.
                    let flight = match unsafe {
                        socket::raw::Endpoint::shutdown(
                            &**this.socket,
                            driver.context(),
                            this.flights,
                            (&target).into(),
                        )
                    } {
                        Ok(flight) => flight,
                        Err(error) => break 'prepare error,
                    };
                    let (saved, _) = member.dispatch().retain();
                    *this.stage = Stage::Shutdown { flight, saved };
                    return ControlFlow::Continue(());
                };
                this.rejected.set(Some(Err(error)));
                return Handler::dispatch(this.endpoint, member.dispatch(), turn, driver);
            }
            Selected::Send(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        let (flight, saved) = match mem::replace(this.stage, Stage::Drain) {
            Stage::Shutdown { flight, saved } => (flight, saved),
            stage => {
                *this.stage = stage;
                return ControlFlow::Break(member.dispatch());
            }
        };
        assert!(
            flight.matches(member.get().token()),
            "terminal shutdown completion"
        );
        let (done, vacant) = member.dispatch().retain();
        let mut output = MaybeUninit::uninit();
        let result = Handler::dispatch(
            this.endpoint.as_mut(),
            done.dispatch(slot::Vacant::new(&mut output)),
            turn,
            &mut *driver,
        );
        this.rejected.set(Some(Ok(result.is_break())));
        drop(result);
        drop(flight);
        Handler::dispatch(this.endpoint, saved.dispatch(vacant), turn, &mut *driver)
    }
}
