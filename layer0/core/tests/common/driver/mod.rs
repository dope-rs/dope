use std::task::Poll;

use dope_core::{driver::route::Identity, io::socket::install::Install};
use o3::alloc;

use crate::common::{contract::submit, file::Inspect};
pub mod accept;
pub mod support;
pub mod task;
pub mod tuning;

use std::{net::SocketAddr, ops::ControlFlow};

use dope_core::{
    driver,
    driver::{life, retained::flight, route, schedule::state::scope::Guard},
    io::{
        fd::handles,
        socket::{install, install::slot},
    },
};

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
            flight::Slots<'d, ID>,
        ),
    ) -> Result<(), alloc::Error>;
}
impl<'env: 'd, 'd, Q, Report: dope_core::io::Report> Scoped<'d>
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
            flight::Slots<'d, ID>,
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

impl<'d> dope_core::executor::root::Root<'d> for Rebind {
    type Output = Result<(handles::Datagram<'d>, SocketAddr), install::Error>;

    fn poll(context: dope_core::executor::root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (_, wake, _, driver) = context.into_parts();
        match Install::bind_udp(driver, crate::common::LOCALHOST, crate::common::DATAGRAM) {
            Err(install::Error::Slot(slot::Error::Retiring { available: 0 })) => {
                wake.wake();
                Poll::Pending
            }
            result => Poll::Ready(result),
        }
    }
}

pub struct Received<'a, 'd, const N: usize> {
    pub sockets: [handles::Descriptor<'d>; N],
    pub targets: [route::Operation<'d, route::KeyTag<1>, route::kind::Recv>; N],
    pub buffer: &'a std::cell::Cell<Option<dope_core::io::recv::Lease<'d>>>,
    pub count: &'a std::cell::Cell<usize>,
}

impl<'d, const N: usize> dope_core::executor::raw::Layout<'d> for Received<'_, 'd, N> {
    type Scope = std::marker::PhantomData<route::KeyTag<1>>;
    type ParkPlan = ();
}

// SAFETY: the exact native descriptors remain owned by the installed receiver.
// The observation slot retains each delivered lease before the next poll.
unsafe impl<'d, const N: usize> dope_core::executor::raw::App<'d> for Received<'_, 'd, N> {
    const ROUTES: driver::settings::Routes =
        driver::settings::Routes::singleton::<route::KeyTag<1>>();

    fn dispatch<'event>(
        this: std::pin::Pin<&mut Self>,
        event: dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: driver::schedule::Turn<'_, 'd>,
        _: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> ControlFlow<dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        match event.select() {
            dope_core::io::event::Selected::RecvData(member) => {
                assert!(
                    this.targets
                        .iter()
                        .any(|target| target.matches(member.get().token()))
                );
                let (done, _) = member.take();
                let (_, _, data) = done.into_parts();
                assert!(this.buffer.replace(Some(data)).is_none());
                this.count.set(this.count.get() + 1);
            }
            dope_core::io::event::Selected::RecvExhausted(member) => {
                assert_eq!(member.get().flow(), dope_core::io::event::batch::Flow::Last);
            }
            other => return ControlFlow::Break(other.into_dispatch()),
        }
        ControlFlow::Continue(())
    }
}

pub struct Socket<'a, 'd> {
    pub target: route::Operation<'d, route::KeyTag<7>, route::kind::Socket>,
    pub done: &'a std::cell::Cell<Option<dope_core::io::event::net::socket::Completion<'d>>>,
    pub count: &'a std::cell::Cell<usize>,
}

impl<'d> dope_core::executor::raw::Layout<'d> for Socket<'_, 'd> {
    type Scope = std::marker::PhantomData<route::KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: the original generation retains live or abandoned creation authority;
// this installed observer returns its exact completion for the ownership join or drop.
unsafe impl<'d> dope_core::executor::raw::App<'d> for Socket<'_, 'd> {
    const ROUTES: driver::settings::Routes =
        driver::settings::Routes::singleton::<route::KeyTag<7>>();

    fn dispatch<'event>(
        this: std::pin::Pin<&mut Self>,
        event: dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: driver::schedule::Turn<'_, 'd>,
        _: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> ControlFlow<dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            dope_core::io::event::Selected::Socket(member) => member,
            other => return ControlFlow::Break(other.into_dispatch()),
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
    pub buffer: &'a std::cell::Cell<Option<dope_core::io::recv::Lease<'d>>>,
    pub count: &'a std::cell::Cell<usize>,
}

impl<'d> dope_core::executor::raw::Layout<'d> for Blocked<'_, 'd> {
    type Scope = std::marker::PhantomData<route::KeyTag<1>>;
    type ParkPlan = ();
}

// SAFETY: both native descriptors remain with this exact installed owner;
// returning the occupied event keeps its buffer in the executor until replay.
unsafe impl<'d> dope_core::executor::raw::App<'d> for Blocked<'_, 'd> {
    const ROUTES: driver::settings::Routes =
        driver::settings::Routes::singleton::<route::KeyTag<1>>();

    fn dispatch<'event>(
        this: std::pin::Pin<&mut Self>,
        event: dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: driver::schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> ControlFlow<dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        let this = this.get_mut();
        this.count.set(this.count.get() + 1);
        if let Some(spare) = this.spare.take() {
            handles::Descriptor::close(spare, driver);
            let event = event.into_dispatch();
            let route = event.route();
            let event = event
                .scoped::<std::marker::PhantomData<route::KeyTag<0>>>()
                .map(|_| ())
                .expect_err("foreign route returns its event");
            assert_eq!(event.route(), route);
            let event = event
                .scoped::<std::marker::PhantomData<route::KeyTag<1>>>()
                .map_err(|miss| miss.route())
                .expect("receive route");
            return ControlFlow::Break(event);
        }
        let member = match event.select() {
            dope_core::io::event::Selected::RecvData(member) => member,
            other => return ControlFlow::Break(other.into_dispatch()),
        };
        let (done, _) = member.take();
        let (_, _, data) = done.into_parts();
        assert_eq!(data.as_slice(), b"direct");
        assert!(this.buffer.replace(Some(data)).is_none());
        ControlFlow::Continue(())
    }
}

pub struct Shutdown<'a, 'd, const N: usize> {
    pub socket: handles::Descriptor<'d>,
    pub targets: [route::Target<'d, route::KeyTag<7>>; N],
    pub seen: &'a mut [bool; N],
    pub total: &'a std::cell::Cell<usize>,
}

impl<'d, const N: usize> dope_core::executor::raw::Layout<'d> for Shutdown<'_, 'd, N> {
    type Scope = std::marker::PhantomData<route::KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: all terminal requests retain this exact descriptor and disjoint
// target generations until the installed application finishes.
unsafe impl<'d, const N: usize> dope_core::executor::raw::App<'d> for Shutdown<'_, 'd, N> {
    const ROUTES: driver::settings::Routes =
        driver::settings::Routes::singleton::<route::KeyTag<7>>();

    fn dispatch<'event>(
        this: std::pin::Pin<&mut Self>,
        event: dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: driver::schedule::Turn<'_, 'd>,
        _: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> ControlFlow<dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            dope_core::io::event::Selected::Send(member) => member,
            other => return ControlFlow::Break(other.into_dispatch()),
        };
        let this = this.get_mut();
        let index = this
            .targets
            .iter()
            .position(|target| {
                target
                    .operation::<route::kind::Send>()
                    .matches(member.get().token())
            })
            .expect("shutdown completion retains its target");
        assert!(!std::mem::replace(&mut this.seen[index], true));
        let valid = match member.get().outcome() {
            Ok(length) => length.into_raw() == 0,
            Err(errno) => index != 0 && errno.code().get() == libc::ENOTCONN,
        };
        assert!(valid, "shutdown success or repeated shutdown failure");
        this.total.set(this.total.get() + 1);
        ControlFlow::Continue(())
    }
}

pub struct Datagrams<'a, 'd> {
    pub socket: handles::Descriptor<'d>,
    pub flight: flight::Flight<'d, route::kind::Recv>,
    pub decoded: &'a std::cell::Cell<Option<dope_core::io::datagram::Decoded<'d>>>,
    pub sequence: &'a std::cell::Cell<usize>,
    pub receives: usize,
    pub finished: &'a std::cell::Cell<bool>,
    pub cancel: &'a std::cell::Cell<bool>,
    pub events: &'a std::cell::Cell<usize>,
}

impl<'d> dope_core::executor::raw::Layout<'d> for Datagrams<'_, 'd> {
    type Scope = std::marker::PhantomData<route::KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: one original socket and receive flight stay installed across all
// datagrams; retained buffers and cancellation refer to that exact flight.
unsafe impl<'d> dope_core::executor::raw::App<'d> for Datagrams<'_, 'd> {
    const ROUTES: driver::settings::Routes =
        driver::settings::Routes::singleton::<route::KeyTag<7>>();
    const PARK: bool = true;

    unsafe fn park<'app, 'driver, 'turn>(
        this: std::pin::Pin<&'app mut Self>,
        _: driver::schedule::Turn<'turn, 'd>,
        driver: &'driver mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        let this = this.get_mut();
        if this.cancel.replace(false) {
            this.flight
                .try_cancel(driver.context())
                .expect("cancel live receive");
        }
    }

    fn dispatch<'event>(
        this: std::pin::Pin<&mut Self>,
        event: dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: driver::schedule::Turn<'_, 'd>,
        _: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> ControlFlow<dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        use dope_core::io::{
            datagram,
            event::{Selected, batch::Flow},
        };
        match event.select() {
            Selected::RecvData(member) => {
                assert!(this.flight.matches(member.get().token()));
                assert_eq!(member.get().flow(), Flow::More);
                let (done, _) = member.take();
                assert!(
                    this.decoded
                        .replace(Some(datagram::Decoded::decode(done.into_parts().2)))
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
            other => return ControlFlow::Break(other.into_dispatch()),
        }
        this.events.set(this.events.get() + 1);
        ControlFlow::Continue(())
    }
}

pub struct RetiredDatagram<'a, 'd> {
    pub socket: handles::Descriptor<'d>,
    pub flight: flight::Flight<'d, route::kind::Recv>,
    pub observed: &'a std::cell::Cell<usize>,
}

impl<'d> dope_core::executor::raw::Layout<'d> for RetiredDatagram<'_, 'd> {
    type Scope = std::marker::PhantomData<route::KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: this exact original socket and flight stay owned until native
// terminal completion; its classified result is reclaimed exactly once.
unsafe impl<'d> dope_core::executor::raw::App<'d> for RetiredDatagram<'_, 'd> {
    const ROUTES: driver::settings::Routes =
        driver::settings::Routes::singleton::<route::KeyTag<7>>();

    fn dispatch<'event>(
        this: std::pin::Pin<&mut Self>,
        event: dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: driver::schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> ControlFlow<dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            dope_core::io::event::Selected::RecvCancelled(member) => member,
            other => return ControlFlow::Break(other.into_dispatch()),
        };
        assert!(this.flight.matches(member.get().token()));
        assert_eq!(member.get().flow(), dope_core::io::event::batch::Flow::Last);
        driver.receive_result(
            member.get().token(),
            member.get().flow(),
            Err(dope_core::Errno::CANCELED),
        );
        this.observed.set(this.observed.get() + 1);
        ControlFlow::Continue(())
    }
}

pub struct FullQueue<'a, 'd> {
    pub sockets: [handles::Datagram<'d>; 8],
    pub receives: flight::Slots<'d, route::KeyTag<0>>,
    pub sends: flight::Slots<'d, route::KeyTag<0>>,
    pub events: &'a std::cell::Cell<usize>,
}

impl<'d> dope_core::executor::raw::Layout<'d> for FullQueue<'_, 'd> {
    type Scope = std::marker::PhantomData<route::KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: all submitted static payloads, sockets and flight groups remain with
// this installed owner through native completion or final quiescence.
unsafe impl<'d> dope_core::executor::raw::App<'d> for FullQueue<'_, 'd> {
    const ROUTES: driver::settings::Routes =
        driver::settings::Routes::singleton::<route::KeyTag<0>>();
    fn dispatch<'event>(
        this: std::pin::Pin<&mut Self>,
        event: dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: driver::schedule::Turn<'_, 'd>,
        _: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> ControlFlow<dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        match event.select() {
            dope_core::io::event::Selected::Send(_) => this.events.set(this.events.get() + 1),
            other => return ControlFlow::Break(other.into_dispatch()),
        }
        ControlFlow::Continue(())
    }
}

pub struct CancelQueue<'a, 'd> {
    pub sockets: [handles::Datagram<'d>; 16],
    pub flights: Vec<flight::Flight<'d, route::kind::Recv>>,
    pub events: &'a std::cell::Cell<usize>,
}

impl<'d> dope_core::executor::raw::Layout<'d> for CancelQueue<'_, 'd> {
    type Scope = std::marker::PhantomData<route::KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: the original sockets and each cancellable flight stay installed
// through every native terminal response and final quiescence.
unsafe impl<'d> dope_core::executor::raw::App<'d> for CancelQueue<'_, 'd> {
    const ROUTES: driver::settings::Routes =
        driver::settings::Routes::singleton::<route::KeyTag<0>>();
    fn dispatch<'event>(
        this: std::pin::Pin<&mut Self>,
        event: dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: driver::schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> ControlFlow<dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            dope_core::io::event::Selected::RecvCancelled(member) => member,
            other => return ControlFlow::Break(other.into_dispatch()),
        };
        driver.receive_result(
            member.get().token(),
            member.get().flow(),
            Err(dope_core::Errno::CANCELED),
        );
        this.events.set(this.events.get() + 1);
        ControlFlow::Continue(())
    }
}

pub struct SocketQueue<'a, 'place, 'd> {
    pub idle: [handles::Datagram<'d>; 8],
    pub started: &'a mut Vec<
        o3::mem::slot::Occupied<'place, dope_core::io::socket::pending::Connection<'d>>,
    >,
    pub socket: handles::Descriptor<'d>,
    pub events: &'a std::cell::Cell<usize>,
}

impl<'d> dope_core::executor::raw::Layout<'d> for SocketQueue<'_, '_, 'd> {
    type Scope = std::marker::PhantomData<route::KeyTag<1>>;
    type ParkPlan = ();
}

// SAFETY: the same original connection slots, descriptors and fixed addresses
// remain owned while this observer drains their actual native completion routes.
unsafe impl<'d> dope_core::executor::raw::App<'d> for SocketQueue<'_, '_, 'd> {
    const ROUTES: driver::settings::Routes =
        driver::settings::Routes::singleton::<route::KeyTag<1>>();
    fn dispatch<'event>(
        this: std::pin::Pin<&mut Self>,
        event: dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: driver::schedule::Turn<'_, 'd>,
        _: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> ControlFlow<dope_core::executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        match event.select() {
            dope_core::io::event::Selected::Connect(_) => this.events.set(this.events.get() + 1),
            other => return ControlFlow::Break(other.into_dispatch()),
        }
        ControlFlow::Continue(())
    }
}
