use dope_core::{
    dope_sys::io::reactor::{
        complete::flags::Flow,
        event::{self, kind},
    },
    io::event::{Control, Entry, Selected},
};
use std::{
    cell::Cell, marker::PhantomData, mem::MaybeUninit, net::SocketAddr, ops::ControlFlow, pin::Pin,
    task::Poll, time::Duration,
};

use dope_core::{
    Backend, Errno,
    driver::{
        self, life,
        result::{SubmitCause, SubmitError, poll::Commit},
        retained::flight,
        route::{self, Identity, KeyTag, indices::SlotIndex},
        schedule, settings,
    },
    executor::{
        self, drive,
        root::{self, Runner as _},
        session::{self, PROPAGATE, Permit},
    },
    io::{
        datagram,
        event::{Dispatch, net::socket},
        fd::{handles, outbound},
        socket::{
            install::{self, Install, slot::Error},
            pending,
        },
        transfer::View,
    },
};
use o3::{
    alloc,
    base::num::{self, Epoch},
    depot::queue::links::Index,
    mem::slot,
};

use crate::common::{self, contract::submit, wake::Seen};

pub mod accept;
pub mod tuning;

pub trait Quiesce {
    fn quiesce(&mut self);
}

impl<Q: executor::Startup, R: event::Report<Event = common::Reported>> Quiesce
    for life::Core<'_, '_, Q, R>
{
    fn quiesce(&mut self) {
        let start = self.driver_ref().clock().now().into();
        assert!(matches!(
            PROPAGATE.run(self, (), (start, Duration::ZERO), |_| ()),
            Err(session::Error::Quiesce {
                drive: drive::Error::QuiescenceTimeout,
                disarm: None,
                ..
            })
        ));
    }
}

pub const FIRST: Index = <Index as num::raw::Word>::ZERO;

pub const SYNC_CLOSE: bool = {
    use dope_core::dope_sys::engine::Native as _;
    Backend::SYNC_CLOSE
};

/// Native fixture operations preserving the borrowed driver and turn.
pub trait Native<'d> {
    fn try_reserve<const ID: u8, const N: u32>(
        &self,
    ) -> Result<outbound::Reserved<'d, KeyTag<ID>>, outbound::Error>;

    fn try_slots<ID: route::Tag, const N: usize>(
        &mut self,
    ) -> Result<flight::raw::Slots<'d, ID>, alloc::Error>;

    fn submit_recv<ID: Identity>(
        &mut self,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, ID>,
    ) -> Result<(), submit::Error>;
}

impl<'d> Native<'d> for driver::Local<'d> {
    fn try_reserve<const ID: u8, const N: u32>(
        &self,
    ) -> Result<outbound::Reserved<'d, KeyTag<ID>>, outbound::Error> {
        outbound::Reserved::try_new(self, settings::FileSlots::fixed::<0, N>().outbound())
    }

    fn try_slots<ID: route::Tag, const N: usize>(
        &mut self,
    ) -> Result<flight::raw::Slots<'d, ID>, alloc::Error> {
        let need = flight::Need::<ID>::new(flight::Capacity::fixed::<N>());
        Ok(self.storage().try_flights(need)?.slots())
    }

    fn submit_recv<ID: Identity>(
        &mut self,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, ID>,
    ) -> Result<(), submit::Error> {
        let slots = self
            .try_slots::<ID, 1>()
            .map_err(submit::Error::Allocation)?;
        let flight = slots
            .recv(&mut *self, fd, target)
            .map_err(submit::Error::Submit)?;
        drop(flight);
        Ok(())
    }
}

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

impl<'d, const N: usize> executor::Observer<'d> for Received<'_, 'd, N> {
    type Scope = PhantomData<route::KeyTag<1>>;

    fn receive<'event>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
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
            Selected::RecvControl(member)
                if matches!(member.get().data(), Control::Exhausted(_)) =>
            {
                assert_eq!(member.get().flow(), Flow::Last);
            }
            other => return ControlFlow::Break(other.dispatch()),
        }
        ControlFlow::Continue(())
    }
}

type SocketCompletion<'d> =
    Entry<'d, kind::Socket, Result<handles::CreatedSlot<'d>, socket::Failure>>;

pub struct Socket<'a, 'd> {
    pub target: route::Operation<'d, route::KeyTag<7>, kind::Socket>,
    pub done: &'a Cell<Option<SocketCompletion<'d>>>,
    pub count: &'a Cell<usize>,
}

impl<'d> executor::Observer<'d> for Socket<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<7>>;

    fn receive<'event>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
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
    pub spare: Cell<Option<handles::Descriptor<'d>>>,
    pub buffer: &'a Cell<Option<crate::common::Received<'d>>>,
    pub count: &'a Cell<usize>,
}

impl<'d> executor::Observer<'d> for Blocked<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<1>>;

    fn delivered<'event, 'i>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        this.count.set(this.count.get() + 1);
        if let Some(spare) = this.spare.take() {
            driver.release(spare);
            let event = event.dispatch();
            let route = event.route();
            let Err(event) = event.scoped::<PhantomData<route::KeyTag<0>>>() else {
                unreachable!("foreign")
            };
            assert_eq!(event.route(), route);
            let Ok(event) = event.scoped::<Self::Scope>() else {
                unreachable!("receive")
            };
            return ControlFlow::Break(event);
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
    pub seen: &'a [Cell<bool>; N],
    pub total: &'a Cell<usize>,
}

impl<'d, const N: usize> executor::Observer<'d> for Shutdown<'_, 'd, N> {
    type Scope = PhantomData<route::KeyTag<7>>;

    fn receive<'event>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            Selected::Send(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        let done = member.get();
        let token = done.token();
        let index = token.slot().index().into_usize();
        assert!(this.targets[index].operation::<kind::Send>().matches(token));
        assert!(!this.seen[index].replace(true));
        let valid = match done.outcome() {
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
    pub flight: flight::Flight<'d, kind::Recv>,
    pub decoded: &'a Cell<Option<datagram::Decoded<'d>>>,
    pub sequence: &'a Cell<usize>,
    pub receives: usize,
    pub finished: &'a Cell<bool>,
    pub cancel: &'a Cell<bool>,
    pub events: &'a Cell<usize>,
}

impl<'d> executor::Observer<'d> for Datagrams<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<7>>;
    const PARK: bool = true;

    fn parked<'i>(
        this: Pin<&Self>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        if this.cancel.replace(false) {
            assert!(
                this.flight.try_cancel(driver.context()).is_ok(),
                "cancel live receive"
            );
        }
    }

    fn receive<'event>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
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
            Selected::RecvControl(member) => {
                let done = member.get();
                match done.data() {
                    Control::Cancelled => assert_eq!(this.sequence.get(), this.receives),
                    Control::Exhausted(_) => assert!(this.sequence.get() + 1 >= this.receives),
                    _ => return ControlFlow::Break(member.dispatch()),
                }
                assert!(this.flight.matches(done.token()));
                assert_eq!(done.flow(), Flow::Last);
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

impl<'d> executor::Observer<'d> for Retired<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<7>>;

    fn delivered<'event, 'i>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        let member = match event.select() {
            Selected::RecvControl(member) if matches!(member.get().data(), Control::Cancelled) => {
                member
            }
            other => return ControlFlow::Break(other.dispatch()),
        };
        let token = member.get().token();
        let flow = member.get().flow();
        assert!(this.flight.matches(token));
        assert_eq!(flow, Flow::Last);
        driver.received(token, flow, Err(Errno::CANCELED));
        this.observed.set(this.observed.get() + 1);
        ControlFlow::Continue(())
    }
}

pub struct FullQueue<'d> {
    pub sockets: [handles::Datagram<'d>; 8],
    pub receives: flight::raw::Slots<'d, KeyTag<0>>,
    pub sends: flight::raw::Slots<'d, KeyTag<0>>,
}

type SessionError = session::Error<Result<usize, drive::Error>>;

#[derive(Debug)]
pub enum RetryError<'e> {
    Submit(SubmitError),
    Drive(drive::Error),
    Session(slot::Occupied<'e, SessionError>),
}

struct Retry<'a, 'd> {
    owner: &'a FullQueue<'d>,
    target: route::Target<'d, KeyTag<0>>,
    retry: bool,
    events: &'a Cell<usize>,
}

impl<'d> FullQueue<'d> {
    pub fn try_run<'e>(
        &self,
        core: &mut life::Core<'_, 'd, (), impl event::Report<Event = common::Reported>>,
        wait: bool,
        error: &'e mut MaybeUninit<SessionError>,
    ) -> Result<(usize, usize), RetryError<'e>> {
        let events = Cell::new(0);
        let targets = core.driver_ref().targets::<KeyTag<0>>();
        let queue = Retry {
            owner: self,
            target: targets.bind(SlotIndex::fixed::<8>(), Epoch::INITIAL),
            retry: wait && SYNC_CLOSE,
            events: &events,
        };
        let (_, driver, schedule) = core.split();
        let mut turn = schedule.begin();
        for (index, socket) in (0_u16..8).zip(&self.sockets) {
            let target = targets.bind(SlotIndex::from(index), Epoch::INITIAL);
            drop(
                self.receives
                    .recv(driver.context(), socket, target)
                    .map_err(RetryError::Submit)?,
            );
        }
        let mut admitted = 0;
        for _ in 0..17 {
            match queue.try_send(driver.context()) {
                Ok(()) => admitted += 1,
                Err(cause) => {
                    assert_eq!(cause.cause(), SubmitCause::Full);
                    break;
                }
            }
        }
        assert!(admitted < 17, "native queue fills before flight storage");
        if wait {
            if let Err(cause) = driver.wait(turn.reactor(), None) {
                core.quiesce();
                return Err(RetryError::Drive(cause.into()));
            }
            if !SYNC_CLOSE && let Err(cause) = queue.try_send(driver.context()) {
                core.quiesce();
                return Err(RetryError::Submit(cause));
            }
        } else {
            assert!(matches!(driver.commit(turn.reactor()), Ok(Commit::Pending)));
        }
        assert!(matches!(driver.commit(turn.reactor()), Ok(Commit::Drained)));
        assert_eq!(
            self.receives
                .recv(driver.context(), &self.sockets[0], queue.target)
                .err()
                .map(|cause| cause.cause()),
            Some(SubmitCause::Full)
        );
        assert!(
            matches!(driver.commit(turn.reactor()), Ok(Commit::Drained)),
            "flight capacity exhaustion does not request publication retry"
        );
        let expected = admitted + usize::from(wait);
        let result = PROPAGATE.run(core, queue, (), |app| {
            app.run_turns(Duration::from_secs(1), Seen::new(&events, expected))
        });
        if let Err(session::Error::Drive(_)) = result {
            core.quiesce();
        }
        result
            .map_err(|cause| RetryError::Session(slot::Vacant::new(error).insert(cause)))?
            .map_err(RetryError::Drive)?;
        Ok((admitted, events.get()))
    }
}

impl<'d> Retry<'_, 'd> {
    fn try_send(&self, driver: &mut driver::Local<'d>) -> Result<(), SubmitError> {
        use dope_core::io::socket::raw::Endpoint as _;

        unsafe {
            self.owner.sockets[0].submit_send(
                driver.into(),
                &self.owner.sends,
                self.target,
                View::prefix(b"retry"),
            )
        }
        .map(drop)
    }
}

impl<'d> executor::Observer<'d> for Retry<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<0>>;

    fn delivered<'event, 'i>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        let member = match event.select() {
            Selected::Send(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        assert!(
            this.target
                .operation::<kind::Send>()
                .matches(member.get().token())
        );
        let count = this.events.get();
        if this.retry && count == 0 {
            assert!(this.try_send(driver.context()).is_ok());
        }
        this.events.set(count + 1);
        ControlFlow::Continue(())
    }
}

pub struct CancelQueue<'a, 'd> {
    pub sockets: [handles::Datagram<'d>; 16],
    pub flights: Vec<flight::Flight<'d, kind::Recv>>,
    pub stopped: usize,
    pub events: &'a Cell<usize>,
}

impl<'d> CancelQueue<'_, 'd> {
    pub(crate) fn retry_cancel(&self, driver: &mut driver::Local<'d>) {
        assert!(matches!(
            self.flights[self.stopped].try_cancel(driver),
            Ok(dope_core::dope_sys::engine::admit::Cancelled::Submitted)
        ));
    }
}

impl<'d> executor::Observer<'d> for CancelQueue<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<0>>;

    fn delivered<'event, 'i>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        let member = match event.select() {
            Selected::RecvControl(member) if matches!(member.get().data(), Control::Cancelled) => {
                member
            }
            other => return ControlFlow::Break(other.dispatch()),
        };
        let token = member.get().token();
        let index = token.slot().index().into_usize();
        assert!(index <= this.stopped && this.flights[index].matches(token));
        driver.received(token, member.get().flow(), Err(Errno::CANCELED));
        let count = this.events.get();
        if SYNC_CLOSE && count == 0 {
            this.retry_cancel(driver.context());
        }
        this.events.set(count + 1);
        ControlFlow::Continue(())
    }
}

pub struct SocketQueue<'a, 'd> {
    pub idle: [handles::Datagram<'d>; 8],
    pub started: &'a mut [pending::Owner<'d, kind::Connect>],
    pub socket: handles::Descriptor<'d>,
    pub events: &'a Cell<usize>,
}

impl<'d> executor::Observer<'d> for SocketQueue<'_, 'd> {
    type Scope = PhantomData<route::KeyTag<1>>;

    fn receive<'event>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        match event.select() {
            Selected::Connect(_) => this.events.set(this.events.get() + 1),
            other => return ControlFlow::Break(other.dispatch()),
        }
        ControlFlow::Continue(())
    }
}
