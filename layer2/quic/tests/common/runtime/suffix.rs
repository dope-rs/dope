use dope::core::dope_sys::io::reactor::event::Report;
use dope::core::io::event::Dispatch;
use std::{cell::Cell, marker::PhantomData, net::SocketAddr, ops::ControlFlow, pin::Pin, rc::Rc};

use dope::core::{
    driver::{
        life::{self, finish::Finish},
        route::{self, KeyTag, Tag as _, kind},
        schedule, settings,
    },
    executor::{self, session::Permit},
    io::datagram::ReceiveError,
};
use dope::manifold::network::datagram::{
    self, send,
    socket::{self, Event, Step},
};
use dope_test::harness::observe::VecCellExt as _;
use dope_test::harness::signals::Gate;
use o3::{
    base::{
        Either::{self, Left, Right},
        cell::region,
    },
    buffer::{bytes::bounded::Suffix, pool},
    mem::slot,
};

type Payload = Either<Either<Vec<u8>, Suffix>, pool::Cursor>;

type Observations<T> = Cell<Vec<T>>;

pub struct Sender {
    pub addr: SocketAddr,
    pub pending: Option<Payload>,
    pub observed: Rc<Observed>,
    pub settled: Gate,
}

#[derive(Default)]
pub struct Observed {
    pub received: Observations<Result<(SocketAddr, usize), ReceiveError>>,
    pub rejected: Cell<Option<datagram::Rejected<Payload>>>,
    pub settlements: Observations<(send::Outcome, Result<Vec<u8>, Returned>)>,
}

#[derive(Debug)]
pub enum Returned {
    Owned,
    Pooled,
}

impl Sender {
    fn packet(&self, packet: Result<(SocketAddr, usize), ReceiveError>) {
        self.observed.received.push(packet);
        self.settled.hit();
    }

    fn send(&mut self, socket: Pin<&mut socket::State<'_, KeyTag<0>, Payload>>) {
        if let Some(payload) = self.pending.take()
            && let Err(rejected) = socket.sender_mut().queue_to(payload, self.addr)
        {
            self.observed.rejected.set(Some(rejected));
            self.settled.hit();
        }
    }

    fn settle(&self, outcome: send::Outcome, payload: slot::Occupied<'_, send::Payload<Payload>>) {
        let returned = match send::Payload::take(payload).into_inner() {
            Left(Right(payload)) => Ok(payload.into_storage()),
            Right(_) => Err(Returned::Pooled),
            Left(Left(_)) => Err(Returned::Owned),
        };
        self.observed.settlements.push((outcome, returned));
        self.settled.hit();
    }
}

#[pin_project::pin_project]
pub struct App<'d> {
    #[pin]
    pub socket: socket::State<'d, KeyTag<0>, Payload>,
    pub sender: Sender,
}

impl<'d> executor::raw::Layout<'d> for App<'d> {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: the installed root retains the pinned socket and every submitted owner through finish.
unsafe impl<'d> executor::raw::App<'d> for App<'d> {
    type Access = ();
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn dispatch<'event, 'i>(
        owner: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        let mut this = owner.project();
        match this.socket.as_mut().receive().dispatch(event, driver) {
            Event::Receive(packet) => this
                .sender
                .packet(packet.map(|(addr, packet)| (addr, packet.len()))),
            Event::Send(member) => {
                if let Some((outcome, payload)) = this.socket.settle(member)? {
                    this.sender.settle(outcome, payload);
                }
            }
            Event::Return(flow) => return flow,
        }
        ControlFlow::Continue(())
    }

    fn parked(
        owner: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()> {
        let mut this = owner.project();
        if !this.socket.sender().is_accepting() {
            while let Some((_, outcome, payload)) =
                this.socket.as_mut().sender_mut().retire(turn.maint())
            {
                this.sender.settle(outcome, payload);
            }
            this.sender.send(this.socket.as_mut());
            this.socket.receive().retry_stop(&mut *driver);
            return ControlFlow::Break(());
        }
        for step in this.socket.as_mut().steps(turn.app()) {
            let result = match step {
                Step::Application => {
                    this.sender.send(this.socket.as_mut());
                    Ok(())
                }
                Step::Receive => this.socket.as_mut().arm(turn.app(), &mut *driver),
                Step::Send => loop {
                    match this.socket.as_mut().send(turn.app(), &mut *driver) {
                        Ok(Some(_)) => {}
                        Ok(None) => break Ok(()),
                        Err(error) => break Err(error),
                    }
                },
            };
            if let Err(error) = result {
                this.sender.packet(Err(ReceiveError::Submit(error)));
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Break(())
    }

    fn progress<const STOP: bool>(
        owner: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        owner.socket.progress(&view.regions().0, state)?;
        if owner.sender.pending.is_some() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    fn observed(
        owner: Pin<&mut Self>,
        target: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'_, 'd>,
        _: &mut region::Cells<region::Identity<'d, 1>>,
    ) -> ControlFlow<()> {
        if target.route() != KeyTag::<0>::ROUTE {
            return ControlFlow::Continue(());
        }
        owner.project().socket.receive().resume();
        ControlFlow::Break(())
    }

    fn shutdown<'i>(
        owner: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        let mut this = owner.project();
        this.socket.as_mut().stop(&mut *driver);
        while let Some((_, outcome, payload)) =
            this.socket.as_mut().sender_mut().retire(turn.maint())
        {
            this.sender.settle(outcome, payload);
        }
    }

    fn finish(
        owner: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        proof: &mut Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        let mut this = owner.project();
        if proof.is_forced() || !this.socket.sender().is_empty() {
            let mut drain = this.socket.as_mut().sender_mut().finish(proof.split().0);
            while let Some((_, outcome, payload)) = drain.pop() {
                this.sender.settle(outcome, payload);
            }
        }
        this.socket.receive().finish(proof);
    }
}
