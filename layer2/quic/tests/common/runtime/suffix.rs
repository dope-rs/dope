use dope::core::dope_sys::io::reactor::event::Report;
use dope::core::io::event::Dispatch;
use std::{cell::Cell, marker::PhantomData, net::SocketAddr, ops::ControlFlow, pin::Pin, rc::Rc};

use dope::core::{
    driver::{
        self,
        life::{self, finish::Finish},
        route::{self, KeyTag, Tag as _, kind},
        schedule, settings,
    },
    executor,
    io::{datagram::ReceiveError, event::Selected},
};
use dope::manifold::network::datagram::{
    self, packet, send,
    socket::{self, Complete as _, Step},
};
use dope_quic::runtime::endpoint::Payload;
use dope_test::harness::observe::VecCellExt as _;
use dope_test::harness::signals::Gate;
use o3::{buffer::pool, mem::slot};

type Observations<T> = Cell<Vec<T>>;

pub struct Sender {
    pub addr: SocketAddr,
    pub pending: Option<Payload<pool::Cursor>>,
    pub observed: Rc<Observed>,
    pub settled: Gate,
}

#[derive(Default)]
pub struct Observed {
    pub received: Observations<Result<(SocketAddr, usize), ReceiveError>>,
    pub rejected: Cell<Option<datagram::Rejected<Payload<pool::Cursor>>>>,
    pub settlements: Observations<(send::Outcome, Result<Vec<u8>, Returned>)>,
}

#[derive(Debug)]
pub enum Returned {
    Owned,
    Pooled,
}

impl Sender {
    fn packet(&self, packet: Result<(SocketAddr, packet::Packet<'_, '_>), ReceiveError>) {
        self.observed
            .received
            .push(packet.map(|(addr, packet)| (addr, packet.len())));
        self.settled.hit();
    }

    fn send(&mut self, socket: Pin<&mut socket::raw::State<'_, KeyTag<0>, Payload<pool::Cursor>>>) {
        if let Some(payload) = self.pending.take()
            && let Err(rejected) = socket.queue_to(payload, self.addr)
        {
            self.observed.rejected.set(Some(rejected));
            self.settled.hit();
        }
    }

    fn settle(
        &self,
        outcome: send::Outcome,
        payload: slot::Occupied<'_, send::Payload<Payload<pool::Cursor>>>,
    ) {
        let returned = match send::Payload::take(payload).into_inner() {
            Payload::Retry(payload) => Ok(payload.into_storage()),
            Payload::Pooled(_) => Err(Returned::Pooled),
            Payload::Owned(_) => Err(Returned::Owned),
        };
        self.observed.settlements.push((outcome, returned));
        self.settled.hit();
    }
}

#[pin_project::pin_project]
pub struct App<'d> {
    #[pin]
    pub socket: socket::raw::State<'d, KeyTag<0>, Payload<pool::Cursor>>,
    pub sender: Sender,
}

impl<'d> executor::raw::Layout<'d> for App<'d> {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: the installed root retains the pinned socket and every submitted owner through finish.
unsafe impl<'d> executor::raw::App<'d> for App<'d> {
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
                if let Some((outcome, payload)) = this.socket.settle(member)? {
                    this.sender.settle(outcome, payload);
                }
                return ControlFlow::Continue(());
            }
            other => return ControlFlow::Break(other.dispatch()),
        };
        if let Some(packet) = received {
            this.sender.packet(packet);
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
        let mut this = owner.project();
        if !this.socket.sender().is_accepting() {
            while let Some((_, outcome, payload)) =
                this.socket.as_mut().sender_mut().retire(turn.maint())
            {
                this.sender.settle(outcome, payload);
            }
            this.sender.send(this.socket.as_mut());
            this.socket.receive().retry_stop(&mut *driver);
            return;
        }
        for step in this.socket.as_mut().steps(turn.app()) {
            let result = match step {
                Step::Application => {
                    this.sender.send(this.socket.as_mut());
                    Ok(())
                }
                Step::Receive => {
                    // SAFETY: this installed root retains its exact socket through finish.
                    unsafe { this.socket.as_mut().arm(turn.app(), &mut *driver) }
                }
                Step::Send => loop {
                    // SAFETY: accepted storage stays pinned until terminal completion or finish.
                    match unsafe { this.socket.as_mut().send(turn.app(), &mut *driver) } {
                        Ok(Some(_)) => {}
                        Ok(None) => break Ok(()),
                        Err(error) => break Err(error),
                    }
                },
            };
            if let Err(error) = result {
                this.sender.packet(Err(ReceiveError::Submit(error)));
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
        if owner.sender.pending.is_some() {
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
        if target.route() != KeyTag::<0>::ROUTE {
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
            let mut drain = this.socket.as_mut().sender_mut().finish(proof);
            while let Some((_, outcome, payload)) = drain.next() {
                this.sender.settle(outcome, payload);
            }
        }
        this.socket.receive().finish(proof);
    }
}
