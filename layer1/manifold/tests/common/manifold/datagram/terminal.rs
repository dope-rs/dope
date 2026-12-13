use dope_core::io::event::Dispatch;
use dope_core::{
    dope_sys::io::reactor::event::{Report, kind},
    io::event::Kind,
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
    dope_sys::io::socket::msg::{self, Header, Iovec},
    driver::{
        life::{self, finish},
        result::SubmitError,
        retained::{self, flight},
        route::KeyTag,
        schedule, settings,
    },
    executor::{self, session::Permit},
    io::{
        event::{Retained, Selected},
        fd::handles,
        socket,
    },
    topology::lending,
};
use dope_test::harness::signals::Gate;
use o3::{base::cell::region, buffer::bytes::bounded, mem::slot};

use crate::common::manifold::datagram::handler::Handler;

pub struct Backing<'a> {
    drops: &'a Cell<u32>,
    header: MaybeUninit<Header>,
    iovecs: MaybeUninit<[Iovec; 1]>,
    addr: socket::Inet,
    payload: MaybeUninit<bounded::Value<[u8; 1]>>,
}

impl Backing<'_> {
    fn message(&mut self) -> msg::Message<'_> {
        let mut builder = msg::Builder::new(&mut self.header);
        builder.name(&self.addr);
        builder.finish(
            &mut self.iovecs,
            self.payload.write(bounded::Value::new([1])),
        )
    }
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

impl<'d> lending::Resume<'d> for Observed<'_, 'd> {}

// SAFETY: both installed owners remain fixed; native quiescence precedes reclamation.
unsafe impl<'d> executor::raw::App<'d> for Observed<'_, 'd> {
    type Access = ();
    const ROUTES: settings::Routes = Handler::<0>::ROUTES;
    const WAKE_ROUTES: settings::Routes = Handler::<0>::WAKE_ROUTES;
    const PARK: bool = true;

    fn child<'i>(owner: Pin<&mut Self>) -> Option<Pin<&mut (impl executor::raw::App<'d> + 'i)>>
    where
        Self: 'i,
    {
        Some(owner.project().endpoint)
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
        for (_, _, backing) in this.retained.finish(proof.split().0) {
            let drops = backing.drops;
            assert_eq!(drops.get(), 0);
            drop(backing);
            assert_eq!(drops.get(), 1);
        }
        if let Some(held) = this.held.take() {
            region::Seed::scope(this.retained, |seed, owner| {
                let (before, after) = seed.split();
                assert!(
                    owner.place(before).is_err(),
                    "held completion retains its slot"
                );
                drop(held);
                assert!(
                    owner.place(after).is_ok(),
                    "last completion releases its slot"
                );
            });
        }
    }

    fn dispatch<'event, 'i>(
        owner: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
        permit: Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        let mut this = owner.project();
        if matches!(&*event, Kind::SendOwned(_))
            && (!matches!(this.stage, Stage::Prepare { .. }) || this.rejected.get().is_some())
        {
            let event = match Handler::dispatch(this.endpoint, event, turn, driver, permit) {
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
        if this.rejected.get().is_some() || !matches!(&*event, Kind::Send(_) | Kind::SendOwned(_)) {
            return Handler::dispatch(this.endpoint, event, turn, driver, permit);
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
                    if let Err(error) = region::Seed::scope(this.retained, |seed, owner| {
                        let (place, slot) = owner.place(seed).map_err(SubmitError::from)?;
                        let native = retained::Admission::try_new(driver.context())?;
                        let filled = slot.insert(Backing {
                            drops,
                            header: MaybeUninit::uninit(),
                            iovecs: MaybeUninit::uninit(),
                            addr: socket::Inet::from(&addr),
                            payload: MaybeUninit::uninit(),
                        });
                        *this.stage = Stage::Drain;
                        native.send_msg(this.socket, place, target, filled, Backing::message);
                        Ok(())
                    }) {
                        break 'prepare error;
                    }
                    member = match this.retained.complete(member) {
                        Err(member) => member,
                        Ok(backing) => {
                            drop(backing);
                            this.rejected.set(Some(Ok(false)));
                            return ControlFlow::Continue(());
                        }
                    };
                    assert_eq!(ptr::from_ref(member.get()), original);
                    let flight =
                        match this
                            .flights
                            .shutdown(driver.context(), this.socket, (&target).into())
                        {
                            Ok(flight) => flight,
                            Err(error) => break 'prepare error,
                        };
                    let (saved, _) = member.dispatch().retain();
                    *this.stage = Stage::Shutdown { flight, saved };
                    return ControlFlow::Continue(());
                };
                this.rejected.set(Some(Err(error)));
                return Handler::dispatch(this.endpoint, member.dispatch(), turn, driver, permit);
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
            driver,
            permit,
        );
        this.rejected.set(Some(Ok(result.is_break())));
        drop(result);
        drop(flight);
        Handler::dispatch(this.endpoint, saved.dispatch(vacant), turn, driver, permit)
    }
}
