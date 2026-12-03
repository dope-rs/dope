use dope_core::io::event::Dispatch;
use std::{marker::PhantomData, mem, net::SocketAddr, num::NonZero, ops::ControlFlow, pin::Pin};

use dope_core::{
    driver::{
        self, life,
        route::{KeyTag, Tag},
        schedule::{self, app, clock},
        settings,
    },
    executor::raw,
    io::{self, datagram::ReceiveError, event::Selected},
};
use dope_manifold::{
    app::creation,
    network::datagram::{
        self, Prepared, Socket, Step,
        packet::{self, Packet},
        send::{self, Outcome, Payload},
    },
};
use dope_test::harness::{observe::VecCellExt, signals::Progress as _};
use o3::{
    buffer::{Residency as _, storage::provided::account},
    mem::slot,
};

use super::owners::{Event, FailingSend, Reinstallation};
use super::{Idle, budget, expected, senders::Busy};
use budget::capacity::{Capacity, Stage};

pub enum State<'a, 'd> {
    Idle(Idle),
    Expected(expected::Expected<'a>),
    Exhaustion(expected::Exhaustion<'d>),
    Busy(Busy),
    Capacity(Capacity),
    Retained(budget::Receive<'d>),
    Backlog(budget::Backlog<'a, 'd>),
    Shutdown(budget::shutdown::State),
    Failing(FailingSend<'d>),
    Reinstallation(Reinstallation<'a, 'd>),
}

#[pin_project::pin_project]
pub struct Handler<'a, 'd> {
    #[pin]
    socket: Socket<'d, KeyTag<0>, Vec<u8>>,
    state: State<'a, 'd>,
}

impl<'a, 'd> Handler<'a, 'd> {
    pub fn bind(
        prepared: Prepared<'d, KeyTag<0>, Vec<u8>>,
        address: SocketAddr,
        state: State<'a, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, creation::Error> {
        Ok(Self {
            socket: prepared.bind(address, driver)?,
            state,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.socket.local_addr()
    }
}

impl<'d> raw::Layout<'d> for Handler<'_, 'd> {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: the socket remains pinned until terminal completion or native quiescence.
unsafe impl<'d> dope_core::topology::lending::raw::Resume<'d> for Handler<'_, 'd> {}

// SAFETY: this root owns the exact socket and its submitted storage through finish.
unsafe impl<'d> raw::App<'d> for Handler<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn dispatch<'event>(
        owner: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let mut this = owner.project();
        let received = match event.select() {
            Selected::RecvData(member) => {
                this.socket.as_mut().receive().data(member, &mut *driver)?
            }
            Selected::RecvEof(member) => {
                this.socket.as_mut().receive().eof(member, &mut *driver)?
            }
            Selected::RecvCancelled(member) => this
                .socket
                .as_mut()
                .receive()
                .cancelled(member, &mut *driver)?,
            Selected::RecvExhausted(member) => this
                .socket
                .as_mut()
                .receive()
                .exhausted(member, &mut *driver)?,
            Selected::RecvStarved(member) => this
                .socket
                .as_mut()
                .receive()
                .starved(member, &mut *driver)?,
            Selected::RecvFailed(member) => this
                .socket
                .as_mut()
                .receive()
                .failed(member, &mut *driver)?,
            Selected::SendOwned(member) => {
                let operation = member.operation();
                let now = driver.driver_ref().clock().now();
                if let Some((outcome, payload)) = this.socket.settle(member)? {
                    this.state
                        .settle(send::Owner::Flight(operation), outcome, payload, now);
                }
                return ControlFlow::Continue(());
            }
            other => return ControlFlow::Break(other.dispatch()),
        };
        if let Some(received) = received {
            this.state.packet(received, this.socket);
        }
        ControlFlow::Continue(())
    }

    unsafe fn park<'app, 'driver, 'turn>(
        owner: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        let now = driver.driver_ref().clock().now();
        let mut this = owner.project();
        if !this.socket.is_accepting() {
            while let Some((owner, outcome, payload)) = this.socket.as_mut().retire(turn.maint()) {
                this.state
                    .settle(send::Owner::Queued(owner), outcome, payload, now);
            }
            this.state.produce(this.socket.as_mut(), now, turn.app());
            this.socket.retry_stop(&mut *driver);
            return;
        }
        for step in this.socket.as_mut().steps(turn.app()) {
            let result = match step {
                Step::Application => {
                    this.state.produce(this.socket.as_mut(), now, turn.app());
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
                this.state
                    .packet(Err(ReceiveError::Submit(error)), this.socket);
                return;
            }
        }
    }

    fn progress<const STOP: bool>(
        owner: Pin<&Self>,
        view: raw::Progress<'_, '_, 'd>,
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
        target: driver::route::Erased<'d, driver::route::kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        if target.route() != <KeyTag<0> as Tag>::ROUTE {
            return false;
        }
        owner.project().socket.resume();
        true
    }

    fn shutdown(
        owner: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        let mut this = owner.project();
        this.socket.as_mut().stop(&mut *driver);
        this.state.stop();
        let now = driver.driver_ref().clock().now();
        while let Some((owner, outcome, payload)) = this.socket.as_mut().retire(turn.maint()) {
            this.state
                .settle(send::Owner::Queued(owner), outcome, payload, now);
        }
    }

    fn finish(
        owner: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        proof: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        let mut this = owner.project();
        let mut sends = this.socket.as_mut().finish_sends(proof);
        let now = proof.clock().now();
        while let Some((owner, outcome, payload)) = sends.next() {
            this.state.settle(owner, outcome, payload, now);
        }
        drop(sends);
        this.socket.finish_receive(proof);
    }
}

impl<'d> State<'_, 'd> {
    fn packet<'turn>(
        &mut self,
        received: Result<(SocketAddr, Packet<'turn, 'd>), ReceiveError>,
        socket: Pin<&mut Socket<'d, KeyTag<0>, Vec<u8>>>,
    ) {
        match self {
            Self::Busy(this) => {
                let (source, packet) = received.expect("valid input");
                assert_eq!((source, packet.as_ref()), (this.addr, &[9][..]));
                this.received.hit();
            }
            Self::Expected(this) => {
                let (_, packet) = match received {
                    Ok(packet) => packet,
                    Err(error) => {
                        let expected = this.failure.take().expect("only the oversized frame fails");
                        assert_eq!(error, expected);
                        return;
                    }
                };
                assert!(
                    this.failure.is_none(),
                    "the rejected frame must be reported before the next packet"
                );
                assert_eq!(packet.as_ref(), this.payload);
                this.gate.hit();
            }
            Self::Exhaustion(this) => {
                let (_, packet) = received.expect("receive a valid datagram");

                {
                    match packet.as_ref() {
                        [1] => {
                            assert!(this.retained.is_none());
                            let retained = socket
                                .as_ref()
                                .retainer()
                                .try_retain(&packet.freeze())
                                .expect("first receive buffer remains retained");
                            this.retained = Some(retained);
                        }
                        bytes => {
                            assert!(matches!(bytes, [2] | [3]), "unexpected exhaustion packet");
                            this.retained
                                .as_ref()
                                .expect("the first packet remains retained");
                            if bytes == [3] {
                                this.done.hit();
                            }
                        }
                    }
                }
            }
            Self::Capacity(this) => {
                received.expect("receive a valid datagram");
                this.received.hit();
            }
            Self::Retained(this) => {
                let (_, packet) = received.expect("receive a valid datagram");

                let packet = packet.freeze();
                let retainer = socket.as_ref().retainer();
                {
                    let Some(retained) = this.retained.take() else {
                        let retained = retainer
                            .try_retain(&packet)
                            .expect("first retained packet fits");
                        this.retained = Some(retained);
                        return;
                    };
                    assert_eq!(retained.as_ref().len(), 1);
                    assert!(matches!(
                        retainer.try_retain(&packet),
                        Err(packet::Cause::Account(account::Cause::Budget(error)))
                        if { let (need, room) = error.into_parts(); (need.get(), room) == (this.capacity, 0) }
                    ));
                }
                let retained = retainer
                    .try_retain(&packet)
                    .expect("released credit admits retained packet");
                this.retained = Some(retained);
                this.done.hit();
            }
            Self::Backlog(this) => {
                let (source, packet) = received.expect("native datagram");
                assert_eq!(
                    packet.as_ref(),
                    [u8::try_from(this.received.hits()).expect("fixture count")]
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
                            .map_err(|rejected| rejected.into_parts().1)
                            .expect("released backlog slot");
                    }
                }
                this.received.hit();
            }
            Self::Shutdown(this) => {
                received.expect("receive a valid datagram");
                let audit = &this.audit;
                audit.receive();
            }
            Self::Failing(this) => {
                received.expect("receive a valid datagram");
                this.received.hit();
            }
            Self::Idle(this) => {
                received.expect("receive a valid datagram");
                this.0.hit();
            }
            Self::Reinstallation(this) => {
                this.received.push(received.map(|(source, _)| source));
            }
        }
    }

    fn produce(
        &mut self,
        mut socket: Pin<&mut Socket<'d, KeyTag<0>, Vec<u8>>>,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
    ) {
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
                        let payload = this.pending[this.next].take().expect("pending owner");
                        match socket.as_mut().queue_to(payload, this.addr) {
                            Ok(_) => this.next += 1,
                            Err(rejected) => {
                                let (payload, cause) = rejected.into_parts();
                                assert_eq!(cause, datagram::RejectCause::QueueFull);
                                this.pending[this.next] = Some(payload);
                                this.rejected.hit();
                                break;
                            }
                        }
                    }
                }
            }
            Self::Capacity(this) => {
                let Some(_permit) = work.permit() else {
                    return;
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
                        let rejected = result
                            .err()
                            .expect("two resident capacities exceed the bound");
                        let (second, cause) = rejected.into_parts();
                        assert_eq!(second.as_ref().as_ptr(), owner);
                        assert_eq!(second.as_ref(), [2]);
                        assert_eq!(second.resident(), resident);
                        assert!(matches!(cause, datagram::RejectCause::Resident {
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
                                datagram::RejectCause::Resident { .. }
                                    | datagram::RejectCause::QueueFull
                            ));
                            this.stage = Stage::Waiting(payload);
                            return;
                        }
                        this.released.hit();
                    }
                    stage => this.stage = stage,
                }
            }
            Self::Shutdown(this) => {
                let Some(lease) = work.lease() else { return };
                let Some(payloads) = this.payloads.take() else {
                    return;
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
                    if matches!(this.mode, budget::shutdown::Mode::Queue) {
                        while work.permit().is_some() {}
                    }
                    this.queued.hit();
                }
            }
            Self::Failing(this) => {
                if this.active.queued.is_some() || this.active.flight.is_some() {
                    return;
                }
                let Some(payload) = this.pending.pop_front() else {
                    return;
                };
                let owner = if datagram::GSO_LIMITS.is_some() && this.prior.flight.is_some() {
                    let payload = io::datagram::Payload::try_gso(
                        payload,
                        NonZero::new(1000).expect("segment size"),
                    )
                    .map_err(o3::mem::Rejected::discard)
                    .expect("admitted shape");
                    socket
                        .as_mut()
                        .queue_payload(payload, this.addr)
                        .map_err(|error| error.cause())
                } else {
                    socket
                        .as_mut()
                        .queue_to(payload, this.addr)
                        .map_err(|error| error.cause())
                }
                .expect("empty send queue");
                assert!(this.accepted.replace(now).is_none());
                assert!(this.active.queued.replace(owner).is_none());
                assert!(this.prior.queued.replace(owner) != Some(owner));
            }
            Self::Reinstallation(this) => {
                if this.current.queued.is_none() && this.current.flight.is_none() {
                    let owner = socket
                        .queue_to(vec![3], this.addr)
                        .ok()
                        .expect("queued payload");
                    assert!(!this.queued.contains(&owner), "queued identity reused");
                    this.queued.push(owner);
                    this.current.queued = Some(owner);
                }
            }
            _ => {}
        }
    }

    fn settle(
        &mut self,
        owner: send::Owner<'d, KeyTag<0>>,
        outcome: Outcome,
        payload: slot::Occupied<'_, Payload<Vec<u8>>>,
        at: clock::Moment<'d>,
    ) {
        match self {
            Self::Busy(this) => {
                assert!(matches!(outcome, Outcome::Sent(bytes) if bytes.into_raw() == 1));
                this.settled.hit();
            }
            Self::Shutdown(this) => {
                assert_eq!(payload.destination, this.addr);
                let bytes = <[u8; 2]>::try_from(payload.as_ref())
                    .expect("indexed shutdown payload has incorrect length");
                this.audit
                    .record(
                        usize::from(u16::from_ne_bytes(bytes)),
                        matches!(outcome, Outcome::Shutdown),
                    )
                    .expect("settlement payload index");
            }
            Self::Failing(this) => {
                let expected = this.active.flight.take().expect("accepted owner");
                assert!(owner == send::Owner::Flight(expected));
                assert!(this.active.queued.is_none());
                let accepted = this.accepted.take().expect("queue acceptance");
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
                let expected = this.current.flight.expect("submitted payload");
                assert!(owner == send::Owner::Flight(expected));
                assert!(matches!(outcome, Outcome::Sent(_)));
                this.settled.hit();
            }
            _ => {}
        }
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
