use {
    crate::common::manifold::datagram::{
        Error,
        budget::{
            self,
            capacity::{Capacity, Stage},
            shutdown,
        },
        expected,
        owners::{Event, FailingSend, Reinstall},
    },
    dope_core::{
        dope_sys::io::reactor::event::Report,
        driver::{
            self,
            life::{self, finish},
            route::{self, KeyTag, Tag, kind},
            schedule::{self, app, clock},
            settings,
        },
        executor,
        io::{
            datagram::{self, ReceiveError},
            event::{Dispatch, Selected},
        },
        topology::lending,
    },
    dope_manifold::{
        app::creation,
        network::datagram::{
            GSO_LIMITS, Prepared, RejectCause,
            packet::{self, Packet},
            plan::{Config, Plan},
            send::{self, Outcome, Payload},
            socket::{self, Complete as _, Step},
        },
    },
    dope_test::harness::{
        observe::VecCellExt,
        signals::{Gate, Progress as _},
    },
    o3::{
        buffer::{Residency as _, storage::provided::account},
        mem::{Rejected, slot},
    },
    std::{
        cell::Cell, marker::PhantomData, mem, net::SocketAddr, num::NonZero, ops::ControlFlow,
        pin::Pin,
    },
};

pub struct Busy {
    pub addr: SocketAddr,
    pub pending: [Vec<u8>; 3],
    pub next: usize,
    pub handled: Gate,
    pub received: Gate,
    pub settled: Gate,
    pub rejected: Gate,
}

pub enum State<'a, 'd> {
    Idle(Gate),
    Expected(expected::Expected<'a>),
    Exhaustion(expected::Exhaustion<'d>),
    Busy(Busy),
    Capacity(Capacity),
    Retained(budget::Receive<'d>),
    Backlog(budget::Backlog<'a, 'd>),
    Shutdown(shutdown::State),
    Failing(FailingSend<'d>),
    Reinstallation(Reinstall<'a, 'd>),
}

#[pin_project::pin_project]
pub struct Handler<'a, 'd> {
    #[pin]
    socket: socket::raw::State<'d, KeyTag<0>, Vec<u8>>,
    state: State<'a, 'd>,
    errors: &'a Cell<Vec<Error>>,
}

impl<'a, 'd> Handler<'a, 'd> {
    pub fn idle(
        gate: Gate,
        addr: SocketAddr,
        errors: &'a Cell<Vec<Error>>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, creation::Error> {
        let config = Config::new(1, 0, 1).map_err(creation::Error::Config)?;
        Self::bind(
            Plan::<KeyTag<0>>::new(config).prepare(driver)?,
            addr,
            State::Idle(gate),
            errors,
            driver,
        )
    }

    pub fn bind(
        prepared: Prepared<'d, KeyTag<0>, Vec<u8>>,
        address: SocketAddr,
        state: State<'a, 'd>,
        errors: &'a Cell<Vec<Error>>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, creation::Error> {
        Ok(Self {
            socket: prepared.bind(address, driver)?,
            state,
            errors,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.socket.local_addr()
    }
}

impl<'d> executor::raw::Layout<'d> for Handler<'_, 'd> {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: the socket remains pinned until terminal completion or native quiescence.
unsafe impl<'d> lending::raw::Resume<'d> for Handler<'_, 'd> {}

// SAFETY: this root owns the exact socket and its submitted storage through finish.
unsafe impl<'d> executor::raw::App<'d> for Handler<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn dispatch<'event>(
        owner: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let mut this = owner.project();
        let received = match event.select() {
            Selected::RecvData(member) => {
                member.complete::<false>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvEof(member) => {
                member.complete::<true>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvCancelled(member) => {
                member.complete::<false>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvExhausted(member) => {
                member.complete::<false>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvStarved(member) => {
                member.complete::<false>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvFailed(member) => {
                member.complete::<false>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::SendOwned(member) => {
                let op = member.operation();
                let now = driver.driver_ref().clock().now();
                if let Some((outcome, payload)) = this.socket.settle(member)? {
                    if let Err(error) =
                        this.state
                            .settle(send::Owner::Flight(op), outcome, payload, now)
                    {
                        this.errors.push(error);
                    }
                }
                return ControlFlow::Continue(());
            }
            other => return ControlFlow::Break(other.dispatch()),
        };
        if let Some(received) = received {
            if let Err(error) = this.state.packet(received, this.socket) {
                this.errors.push(error);
            }
        }
        ControlFlow::Continue(())
    }

    unsafe fn park<'app, 'driver, 'turn>(
        owner: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        let now = driver.driver_ref().clock().now();
        let mut this = owner.project();
        if !this.socket.sender().is_accepting() {
            while let Some((owner, outcome, payload)) =
                this.socket.as_mut().sender_mut().retire(turn.maint())
            {
                if let Err(error) =
                    this.state
                        .settle(send::Owner::Queued(owner), outcome, payload, now)
                {
                    this.errors.push(error);
                }
            }
            if let Err(error) = this.state.produce(this.socket.as_mut(), now, turn.app()) {
                this.errors.push(error);
            }
            this.socket.receive().retry_stop(&mut *driver);
            return;
        }
        for step in this.socket.as_mut().steps(turn.app()) {
            let result = match step {
                Step::Application => {
                    if let Err(error) = this.state.produce(this.socket.as_mut(), now, turn.app()) {
                        this.errors.push(error);
                    }
                    Ok(())
                }
                Step::Receive => {
                    // SAFETY: the installed root retains this pinned socket through finish.
                    unsafe { this.socket.as_mut().arm(turn.app(), &mut *driver) }
                }
                Step::Send => loop {
                    // SAFETY: submitted owners remain in this socket until terminal CQ or finish.
                    match unsafe { this.socket.as_mut().send(turn.app(), &mut *driver) } {
                        Ok(Some(transfer)) => this.state.transfer(transfer),
                        Ok(None) => break Ok(()),
                        Err(error) => break Err(error),
                    }
                },
            };
            if let Err(error) = result {
                if let Err(error) = this
                    .state
                    .packet(Err(ReceiveError::Submit(error)), this.socket)
                {
                    this.errors.push(error);
                }
                return;
            }
        }
    }

    fn progress<const STOP: bool>(
        owner: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        owner.socket.progress(&view.regions().0, state)?;
        if owner.state.is_runnable() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        owner: Pin<&'app mut Self>,
        target: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        if target.route() != <KeyTag<0> as Tag>::ROUTE {
            return ControlFlow::Continue(());
        }
        owner.project().socket.receive().resume();
        ControlFlow::Break(())
    }

    fn shutdown(
        owner: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        let mut this = owner.project();
        this.socket.as_mut().stop(&mut *driver);
        this.state.stop();
        let now = driver.driver_ref().clock().now();
        while let Some((owner, outcome, payload)) =
            this.socket.as_mut().sender_mut().retire(turn.maint())
        {
            if let Err(error) = this
                .state
                .settle(send::Owner::Queued(owner), outcome, payload, now)
            {
                this.errors.push(error);
            }
        }
    }

    fn finish(
        owner: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        proof: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        let mut this = owner.project();
        let mut sends = this.socket.as_mut().sender_mut().finish(proof);
        let now = proof.clock().now();
        while let Some((owner, outcome, payload)) = sends.next() {
            if let Err(error) = this.state.settle(owner, outcome, payload, now) {
                this.errors.push(error);
            }
        }
        drop(sends);
        this.socket.receive().finish(proof);
    }
}

impl<'d> State<'_, 'd> {
    fn packet<'turn>(
        &mut self,
        received: Result<(SocketAddr, Packet<'turn, 'd>), ReceiveError>,
        socket: Pin<&mut socket::raw::State<'d, KeyTag<0>, Vec<u8>>>,
    ) -> Result<(), Error> {
        use o3::buffer::raw::Freeze as _;

        let (source, packet) = match received {
            Ok(packet) => packet,
            Err(error) => {
                match self {
                    Self::Expected(this) => assert_eq!(Some(error), this.failure.take()),
                    Self::Reinstallation(this) => this.received.push(Err(error)),
                    _ => return Err(Error::Receive(error)),
                }
                return Ok(());
            }
        };
        match self {
            Self::Busy(this) => {
                assert_eq!((source, packet.as_ref()), (this.addr, &[9][..]));
                this.received.hit();
            }
            Self::Expected(this) => {
                assert!(
                    this.failure.is_none(),
                    "the rejected frame must be reported before the next packet"
                );
                assert_eq!(packet.as_ref(), this.payload);
                this.gate.hit();
            }
            Self::Exhaustion(this) => match packet.as_ref() {
                [1] => {
                    assert!(this.retained.is_none());
                    let retained = socket
                        .as_ref()
                        .retainer()
                        .try_retain(&packet.freeze())
                        .map_err(Error::Retain)?;
                    this.retained = Some(retained);
                }
                bytes => {
                    assert!(matches!(bytes, [2] | [3]), "unexpected exhaustion packet");
                    assert!(this.retained.is_some(), "the first packet remains retained");
                    if bytes == [3] {
                        this.done.hit();
                    }
                }
            },
            Self::Capacity(this) => {
                drop(packet);
                this.received.hit();
            }
            Self::Retained(this) => {
                let packet = packet.freeze();
                let retainer = socket.as_ref().retainer();
                {
                    let Some(retained) = this.retained.take() else {
                        let retained = retainer.try_retain(&packet).map_err(Error::Retain)?;
                        this.retained = Some(retained);
                        return Ok(());
                    };
                    assert_eq!(retained.as_ref().len(), 1);
                    assert!(matches!(
                        retainer.try_retain(&packet),
                        Err(packet::Cause::Account(account::Cause::Budget(error)))
                        if { let (need, room) = error.into_parts(); (need.get(), room) == (this.capacity, 0) }
                    ));
                }
                let retained = retainer.try_retain(&packet).map_err(Error::Retain)?;
                this.retained = Some(retained);
                this.done.hit();
            }
            Self::Backlog(this) => {
                assert!(
                    matches!(packet.as_ref(), [byte] if u32::from(*byte) == this.received.hits())
                );
                let pointer = packet.as_ref().as_ptr();
                match this.packets.try_push(source, packet) {
                    Ok(()) => assert_eq!(this.received.hits(), 0),
                    Err(rejected) => {
                        let (packet, cause) = rejected.into_parts();
                        assert_eq!((cause.used(), cause.capacity()), (1, 1));
                        assert_eq!(packet.as_ref().as_ptr(), pointer);
                        this.packets.clear();
                        this.packets
                            .try_push(source, packet)
                            .map_err(|rejected| Error::Backlog(rejected.into_parts().1))?;
                    }
                }
                this.received.hit();
            }
            Self::Shutdown(this) => {
                drop(packet);
                let audit = &this.audit;
                audit.receive();
            }
            Self::Failing(this) => {
                drop(packet);
                this.received.hit();
            }
            Self::Idle(this) => {
                drop(packet);
                this.hit();
            }
            Self::Reinstallation(this) => {
                drop(packet);
                this.received.push(Ok(source));
            }
        }
        Ok(())
    }

    fn produce(
        &mut self,
        mut socket: Pin<&mut socket::raw::State<'d, KeyTag<0>, Vec<u8>>>,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
    ) -> Result<(), Error> {
        match self {
            Self::Busy(this) => {
                while work.permit().is_some() {
                    this.handled.hit();
                    let attempts = if this.next == 0 { 2 } else { 1 };
                    for _ in 0..attempts {
                        if this.next == this.pending.len()
                            || this.next == 2
                                && (this.received.hits() == 0 || this.settled.hits() < 2)
                        {
                            break;
                        }
                        let payload = mem::take(&mut this.pending[this.next]);
                        match socket.as_mut().queue_to(payload, this.addr) {
                            Ok(_) => this.next += 1,
                            Err(rejected) => {
                                let (payload, cause) = rejected.into_parts();
                                assert_eq!(cause, RejectCause::QueueFull);
                                this.pending[this.next] = payload;
                                this.rejected.hit();
                                break;
                            }
                        }
                    }
                }
            }
            Self::Capacity(this) => {
                let Some(_permit) = work.permit() else {
                    return Ok(());
                };
                let stage = mem::replace(&mut this.stage, Stage::Done);
                match stage {
                    Stage::Initial(first, second) => {
                        let outcome = socket.as_mut().queue_to(first, this.addr);
                        assert!(
                            outcome.is_ok(),
                            "first datagram fits resident budget: {:?}",
                            outcome.as_ref().err().map(|error| error.cause()),
                        );
                        let owner = second.as_ref().as_ptr();
                        let resident = second.resident();
                        let result = socket.as_mut().queue_to(second, this.addr);
                        let rejected = result.err().ok_or(Error::Accepted)?;
                        let (second, cause) = rejected.into_parts();
                        assert_eq!(second.as_ref().as_ptr(), owner);
                        assert_eq!(second.as_ref(), [2]);
                        assert_eq!(second.resident(), resident);
                        assert!(matches!(cause, RejectCause::Resident {
                        required, available: 0,
                    } if required.get() == resident));
                        this.stage = Stage::Waiting(second);
                    }
                    Stage::Waiting(payload) => {
                        let owner = payload.as_ref().as_ptr();
                        let resident = payload.resident();
                        if let Err(rejected) = socket.as_mut().queue_to(payload, this.addr) {
                            let (payload, cause) = rejected.into_parts();
                            assert_eq!(payload.as_ref().as_ptr(), owner);
                            assert_eq!(payload.as_ref(), [2]);
                            assert_eq!(payload.resident(), resident);
                            assert!(matches!(
                                cause,
                                RejectCause::Resident { .. } | RejectCause::QueueFull
                            ));
                            this.stage = Stage::Waiting(payload);
                            return Ok(());
                        }
                        this.released.hit();
                    }
                    stage => this.stage = stage,
                }
            }
            Self::Shutdown(this) => {
                let Some(lease) = work.lease() else {
                    return Ok(());
                };
                let Some(payloads) = this.payloads.take() else {
                    return Ok(());
                };
                let _permit = lease.commit();
                {
                    for payload in payloads {
                        let outcome = socket.as_mut().queue_to(payload, this.addr);
                        assert!(
                            outcome.is_ok(),
                            "shutdown fixture queue capacity: {:?}",
                            outcome.as_ref().err().map(|error| error.cause()),
                        );
                    }
                    if matches!(this.mode, shutdown::Mode::Queue) {
                        while work.permit().is_some() {}
                    }
                    this.queued.hit();
                }
            }
            Self::Failing(this) => {
                if this.active.queued.is_some() || this.active.flight.is_some() {
                    return Ok(());
                }
                let Some(payload) = this.pending.pop_front() else {
                    return Ok(());
                };
                let owner = if GSO_LIMITS.is_some() && this.prior.flight.is_some() {
                    let payload = datagram::raw::Payload::try_gso(
                        payload,
                        NonZero::<u16>::MIN.saturating_add(999),
                    )
                    .map_err(Rejected::discard)
                    .map_err(Error::Gso)?;
                    socket
                        .as_mut()
                        .sender_mut()
                        .payload(payload, this.addr)
                        .map_err(|error| error.cause())
                } else {
                    socket
                        .as_mut()
                        .queue_to(payload, this.addr)
                        .map_err(|error| error.cause())
                }
                .map_err(Error::Rejected)?;
                assert!(this.accepted.replace(now).is_none());
                assert!(this.active.queued.replace(owner).is_none());
                assert!(this.prior.queued.replace(owner) != Some(owner));
            }
            Self::Reinstallation(this) => {
                if this.current.queued.is_none() && this.current.flight.is_none() {
                    let owner = socket
                        .queue_to(vec![3], this.addr)
                        .map_err(|error| Error::Rejected(error.cause()))?;
                    assert!(!this.queued.contains(&owner), "queued identity reused");
                    this.queued.push(owner);
                    this.current.queued = Some(owner);
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn settle(
        &mut self,
        owner: send::Owner<'d, KeyTag<0>>,
        outcome: Outcome,
        payload: slot::Occupied<'_, Payload<Vec<u8>>>,
        at: clock::Moment<'d>,
    ) -> Result<(), Error> {
        match self {
            Self::Busy(this) => {
                assert!(matches!(outcome, Outcome::Sent(bytes) if bytes.into_raw() == 1));
                this.settled.hit();
            }
            Self::Shutdown(this) => {
                assert_eq!(payload.destination, this.addr);
                let bytes = match payload.as_ref() {
                    [first, second] => [*first, *second],
                    bytes => return Err(Error::Length(bytes.len())),
                };
                this.audit
                    .record(
                        usize::from(u16::from_ne_bytes(bytes)),
                        matches!(outcome, Outcome::Shutdown),
                    )
                    .map_err(Error::Index)?;
            }
            Self::Failing(this) => {
                let expected = this.active.flight.take().ok_or(Error::Flight)?;
                assert!(owner == send::Owner::Flight(expected));
                assert!(this.active.queued.is_none());
                let accepted = this.accepted.take().ok_or(Error::Clock)?;
                assert!(
                    at >= accepted,
                    "terminal observation preceded queue acceptance"
                );
                let addr = payload.destination;
                this.events.push(Event {
                    addr,
                    outcome,
                    payload: Payload::take(payload),
                });
                this.settled.hit();
            }
            Self::Reinstallation(this) => {
                let expected = this.current.flight.ok_or(Error::Flight)?;
                assert!(owner == send::Owner::Flight(expected));
                assert!(matches!(outcome, Outcome::Sent(_)));
                this.settled.hit();
            }
            _ => {}
        }
        Ok(())
    }

    fn transfer(&mut self, transfer: send::Transfer<'d, KeyTag<0>>) {
        match self {
            Self::Failing(this) => {
                assert!(this.active.queued.take() == Some(transfer.queued()));
                assert!(this.active.flight.replace(transfer.flight()).is_none());
                assert!(this.prior.flight.replace(transfer.flight()) != Some(transfer.flight()));
            }
            Self::Reinstallation(this) => {
                assert!(this.current.queued.take() == Some(transfer.queued()));
                let owner = transfer.flight();
                assert!(!this.flights.contains(&owner), "flight identity reused");
                this.flights.push(owner);
                this.current.flight = Some(owner);
            }
            _ => {}
        }
    }

    fn stop(&mut self) {
        match self {
            Self::Backlog(this) if !this.packets.is_empty() => {
                this.packets.clear();
                this.cleared.hit();
            }
            Self::Shutdown(this) => this.audit.stop(),
            _ => {}
        }
    }

    fn is_runnable(&self) -> bool {
        match self {
            Self::Busy(this) => this.next < this.pending.len(),
            Self::Capacity(this) => matches!(this.stage, Stage::Initial(..)),
            Self::Shutdown(this) => this.payloads.is_some(),
            Self::Failing(this) => {
                !this.pending.is_empty()
                    && this.active.queued.is_none()
                    && this.active.flight.is_none()
            }
            Self::Reinstallation(this) => {
                this.current.queued.is_none() && this.current.flight.is_none()
            }
            _ => false,
        }
    }
}
