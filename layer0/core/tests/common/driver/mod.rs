use dope_core::{
    dope_sys::io::reactor::{
        complete::flags::Flow,
        event::{self, Entry, kind},
    },
    io::event::Selected,
};
use std::{
    cell::Cell, marker::PhantomData, mem, net::SocketAddr, ops::ControlFlow, pin::Pin, task::Poll,
};

use dope_core::{
    Errno,
    driver::{
        self, life,
        retained::flight,
        route::{self, Identity},
        schedule::{self, state::Guard},
        settings,
    },
    executor::{self, root},
    io::{
        datagram,
        event::{Dispatch, net::socket},
        fd::handles,
        socket::{
            install::{self, Install, slot::Error},
            pending,
        },
    },
};
use o3::{alloc, mem::slot};

use crate::common::{self, contract::submit, file::Inspect};

pub mod accept;
pub mod support;
pub mod task;
pub mod tuning;

pub struct Open;

impl Inspect for Open {
    fn contains(&self, fd: libc::c_int) -> bool {
        // SAFETY: F_GETFD only queries the integer descriptor and writes no memory.
        unsafe { libc::fcntl(fd, libc::F_GETFD) >= 0 }
    }
}

pub trait Scoped<'d> {
    fn run_turn<R>(
        &mut self,
        op: impl for<'context, 'turn> FnOnce(
            &'context mut driver::Local<'d>,
            &mut Guard<'turn, 'd>,
        ) -> R,
    ) -> R;
    fn with_flights<ID: Identity, const N: usize>(
        &mut self,
        f: impl for<'a, 'turn> FnOnce(
            &'a mut driver::Local<'d>,
            &mut Guard<'turn, 'd>,
            flight::raw::Slots<'d, ID>,
        ),
    ) -> Result<(), alloc::Error>;
}
impl<'env: 'd, 'd, Q, Report: event::Report<Event = crate::common::Reported>> Scoped<'d>
    for life::Core<'env, 'd, Q, Report>
{
    fn run_turn<R>(
        &mut self,
        op: impl for<'context, 'turn> FnOnce(
            &'context mut driver::Local<'d>,
            &mut Guard<'turn, 'd>,
        ) -> R,
    ) -> R {
        let (_, context, schedule) = self.split();
        let mut turn = schedule.begin();
        op(context.context(), &mut turn)
    }
    fn with_flights<ID: Identity, const N: usize>(
        &mut self,
        f: impl for<'a, 'turn> FnOnce(
            &'a mut driver::Local<'d>,
            &mut Guard<'turn, 'd>,
            flight::raw::Slots<'d, ID>,
        ),
    ) -> Result<(), alloc::Error> {
        self.run_turn(|context, turn| {
            let slots = (context
                .storage()
                .try_flights(flight::Need::<ID>::new(flight::Capacity::fixed::<N>())))?;
            let slots = slots.slots();
            f(context, turn, slots);
            Ok(())
        })
    }
}

/// Native fixture operations preserving the borrowed driver and turn.
pub trait Native<'d> {
    fn submit_recv<ID: Identity>(
        &mut self,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, ID>,
    ) -> Result<(), submit::Error>;
}

impl<'d> Native<'d> for driver::Local<'d> {
    fn submit_recv<ID: Identity>(
        &mut self,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, ID>,
    ) -> Result<(), submit::Error> {
        let slots = self
            .storage()
            .try_flights(flight::Need::<ID>::new(flight::Capacity::fixed::<1>()))
            .map_err(submit::Error::Allocation)?
            .slots();
        let flight = slots
            .recv(&mut *self, fd, target)
            .map_err(submit::Error::Submit)?;
        drop(flight);
        Ok(())
    }
}

pub mod polling;

pub struct Rebind;

impl<'d> root::Root<'d> for Rebind {
    type Output = Result<(handles::Datagram<'d>, SocketAddr), install::Error>;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (_, wake, _, driver) = context.into_parts();
        match Install::bind_udp(driver, common::LOCALHOST, common::DATAGRAM) {
            Err(install::Error::Slot(Error::Retiring { available: 0 })) => {
                wake.wake();
                Poll::Pending
            }
            result => Poll::Ready(result),
        }
    }
}

pub struct Received<'a, 'd, const N: usize> {
    pub sockets: [handles::Descriptor<'d>; N],
    pub targets: [route::Operation<'d, route::KeyTag<1>, kind::Recv>; N],
    pub buffer: &'a Cell<Option<crate::common::Received<'d>>>,
    pub count: &'a Cell<usize>,
}

impl<'d, const N: usize> executor::raw::Layout<'d> for Received<'_, 'd, N> {
    type Scope = PhantomData<route::KeyTag<1>>;
    type ParkPlan = ();
}

// SAFETY: the exact native descriptors remain owned by the installed receiver.
// The observation slot retains each delivered lease before the next poll.
unsafe impl<'d, const N: usize> executor::raw::App<'d> for Received<'_, 'd, N> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<1>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        match event.select() {
            Selected::RecvData(member) => {
                assert!(
                    this.targets
                        .iter()
                        .any(|target| target.matches(member.get().token()))
                );
                let (done, _) = member.take();
                let (_, _, data) = done.into_batch();
                assert!(this.buffer.replace(Some(data)).is_none());
                this.count.set(this.count.get() + 1);
            }
            Selected::RecvExhausted(member) => {
                assert_eq!(member.get().flow(), Flow::Last);
            }
            other => return ControlFlow::Break(other.dispatch()),
        }
        ControlFlow::Continue(())
    }
}

pub struct Socket<'a, 'd> {
    pub target: route::Operation<'d, route::KeyTag<7>, kind::Socket>,
    pub done: &'a Cell<
        Option<
            Entry<
                flight::Complete<'d>,
                kind::Socket,
                Result<handles::CreatedSlot<'d>, socket::Failure>,
            >,
        >,
    >,
    pub count: &'a Cell<usize>,
}

impl<'d> executor::raw::Layout<'d> for Socket<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: the original generation retains live or abandoned creation authority;
// this installed observer returns its exact completion for the ownership join or drop.
unsafe impl<'d> executor::raw::App<'d> for Socket<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<7>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            Selected::Socket(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        assert!(this.target.matches(member.get().token()));
        let (done, _) = member.take();
        assert!(this.done.replace(Some(done)).is_none());
        this.count.set(this.count.get() + 1);
        ControlFlow::Continue(())
    }
}

pub struct Blocked<'a, 'd> {
    pub socket: handles::Descriptor<'d>,
    pub spare: Option<handles::Descriptor<'d>>,
    pub buffer: &'a Cell<Option<crate::common::Received<'d>>>,
    pub count: &'a Cell<usize>,
}

impl<'d> executor::raw::Layout<'d> for Blocked<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<1>>;
    type ParkPlan = ();
}

// SAFETY: both native descriptors remain with this exact installed owner;
// returning the occupied event keeps its buffer in the executor until replay.
unsafe impl<'d> executor::raw::App<'d> for Blocked<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<1>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let this = this.get_mut();
        this.count.set(this.count.get() + 1);
        if let Some(spare) = this.spare.take() {
            driver.release(spare);
            let event = event.dispatch();
            let route = event.route();
            let foreign = event.scoped::<PhantomData<route::KeyTag<0>>>();
            assert!(foreign.is_err(), "foreign route returns its event");
            if let Err(event) = foreign {
                assert_eq!(event.route(), route);
                let receive = event.scoped::<PhantomData<route::KeyTag<1>>>();
                assert!(receive.is_ok(), "receive route");
                if let Ok(event) = receive {
                    return ControlFlow::Break(event);
                }
            }
            return ControlFlow::Continue(());
        }
        let member = match event.select() {
            Selected::RecvData(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        let (done, _) = member.take();
        let (_, _, data) = done.into_batch();
        assert_eq!(data.as_ref(), b"direct");
        assert!(this.buffer.replace(Some(data)).is_none());
        ControlFlow::Continue(())
    }
}

pub struct Shutdown<'a, 'd, const N: usize> {
    pub socket: handles::Descriptor<'d>,
    pub targets: [route::Target<'d, route::KeyTag<7>>; N],
    pub seen: &'a mut [bool; N],
    pub total: &'a Cell<usize>,
}

impl<'d, const N: usize> executor::raw::Layout<'d> for Shutdown<'_, 'd, N> {
    type Scope = PhantomData<route::KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: all terminal requests retain this exact descriptor and disjoint
// target generations until the installed application finishes.
unsafe impl<'d, const N: usize> executor::raw::App<'d> for Shutdown<'_, 'd, N> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<7>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            Selected::Send(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        let this = this.get_mut();
        let found = this.targets.iter().enumerate().any(|(index, target)| {
            if !target
                .operation::<kind::Send>()
                .matches(member.get().token())
            {
                return false;
            }
            assert!(!mem::replace(&mut this.seen[index], true));
            let valid = match member.get().outcome() {
                Ok(length) => length.into_raw() == 0,
                Err(errno) => index != 0 && errno.code().get() == libc::ENOTCONN,
            };
            assert!(valid, "shutdown success or repeated shutdown failure");
            true
        });
        assert!(found, "shutdown completion retains its target");
        this.total.set(this.total.get() + 1);
        ControlFlow::Continue(())
    }
}

pub struct Datagrams<'a, 'd> {
    pub socket: handles::Descriptor<'d>,
    pub flight: flight::Flight<'d, kind::Recv>,
    pub decoded: &'a Cell<Option<datagram::Decoded<'d>>>,
    pub sequence: &'a Cell<usize>,
    pub receives: usize,
    pub finished: &'a Cell<bool>,
    pub cancel: &'a Cell<bool>,
    pub events: &'a Cell<usize>,
}

impl<'d> executor::raw::Layout<'d> for Datagrams<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: one original socket and receive flight stay installed across all
// datagrams; retained buffers and cancellation refer to that exact flight.
unsafe impl<'d> executor::raw::App<'d> for Datagrams<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<7>>();
    const PARK: bool = true;

    unsafe fn park<'app, 'driver, 'turn>(
        this: Pin<&'app mut Self>,
        _: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<
            'd,
            impl event::Report<Event = crate::common::Reported>,
        >,
    ) where
        'd: 'driver + 'turn,
    {
        let this = this.get_mut();
        if this.cancel.replace(false) {
            assert!(
                this.flight.try_cancel(driver.context()).is_ok(),
                "cancel live receive"
            );
        }
    }

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        match event.select() {
            Selected::RecvData(member) => {
                assert!(this.flight.matches(member.get().token()));
                assert_eq!(member.get().flow(), Flow::More);
                let (done, _) = member.take();
                assert!(
                    this.decoded
                        .replace(Some(datagram::Decoded::decode(done.into_batch().2)))
                        .is_none()
                );
            }
            Selected::RecvCancelled(member) => {
                assert!(this.flight.matches(member.get().token()));
                assert_eq!(member.get().flow(), Flow::Last);
                assert_eq!(this.sequence.get(), this.receives);
                assert!(!this.finished.replace(true));
            }
            Selected::RecvExhausted(member) => {
                assert!(this.flight.matches(member.get().token()));
                assert_eq!(member.get().flow(), Flow::Last);
                assert!(this.sequence.get() + 1 >= this.receives);
                assert!(!this.finished.replace(true));
            }
            other => return ControlFlow::Break(other.dispatch()),
        }
        this.events.set(this.events.get() + 1);
        ControlFlow::Continue(())
    }
}

pub struct Retired<'a, 'd> {
    pub socket: handles::Descriptor<'d>,
    pub flight: flight::Flight<'d, kind::Recv>,
    pub observed: &'a Cell<usize>,
}

impl<'d> executor::raw::Layout<'d> for Retired<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: this exact original socket and flight stay owned until native
// terminal completion; its classified result is reclaimed exactly once.
unsafe impl<'d> executor::raw::App<'d> for Retired<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<7>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            Selected::RecvCancelled(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        assert!(this.flight.matches(member.get().token()));
        assert_eq!(member.get().flow(), Flow::Last);
        driver.received(
            member.get().token(),
            member.get().flow(),
            Err(Errno::CANCELED),
        );
        this.observed.set(this.observed.get() + 1);
        ControlFlow::Continue(())
    }
}

pub struct FullQueue<'a, 'd> {
    pub sockets: [handles::Datagram<'d>; 8],
    pub receives: flight::raw::Slots<'d, route::KeyTag<0>>,
    pub sends: flight::raw::Slots<'d, route::KeyTag<0>>,
    pub events: &'a Cell<usize>,
}

impl<'d> executor::raw::Layout<'d> for FullQueue<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: all submitted static payloads, sockets and flight groups remain with
// this installed owner through native completion or final quiescence.
unsafe impl<'d> executor::raw::App<'d> for FullQueue<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<0>>();
    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        match event.select() {
            Selected::Send(_) => this.events.set(this.events.get() + 1),
            other => return ControlFlow::Break(other.dispatch()),
        }
        ControlFlow::Continue(())
    }
}

pub struct CancelQueue<'a, 'd> {
    pub sockets: [handles::Datagram<'d>; 16],
    pub flights: Vec<flight::Flight<'d, kind::Recv>>,
    pub events: &'a Cell<usize>,
}

impl<'d> executor::raw::Layout<'d> for CancelQueue<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: the original sockets and each cancellable flight stay installed
// through every native terminal response and final quiescence.
unsafe impl<'d> executor::raw::App<'d> for CancelQueue<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<0>>();
    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            Selected::RecvCancelled(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        driver.received(
            member.get().token(),
            member.get().flow(),
            Err(Errno::CANCELED),
        );
        this.events.set(this.events.get() + 1);
        ControlFlow::Continue(())
    }
}

pub struct SocketQueue<'a, 'place, 'd> {
    pub idle: [handles::Datagram<'d>; 8],
    pub started: &'a mut Vec<slot::Occupied<'place, pending::raw::Owner<'d, kind::Connect, ()>>>,
    pub socket: handles::Descriptor<'d>,
    pub events: &'a Cell<usize>,
}

impl<'d> executor::raw::Layout<'d> for SocketQueue<'_, '_, 'd> {
    type Scope = PhantomData<route::KeyTag<1>>;
    type ParkPlan = ();
}

// SAFETY: the same original connection slots, descriptors and fixed addresses
// remain owned while this observer drains their actual native completion routes.
unsafe impl<'d> executor::raw::App<'d> for SocketQueue<'_, '_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<1>>();
    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        match event.select() {
            Selected::Connect(_) => this.events.set(this.events.get() + 1),
            other => return ControlFlow::Break(other.dispatch()),
        }
        ControlFlow::Continue(())
    }
}
