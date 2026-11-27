use std::{cell::Cell, marker::PhantomData, net::SocketAddr, ops::ControlFlow, pin::Pin, rc::Rc};

use dope::core::{
    driver::{
        self, life,
        route::{KeyTag, Tag as _},
        schedule, settings,
    },
    executor::raw,
    io::{self, datagram::ReceiveError, event::Selected},
};
use dope::manifold::network::datagram::{self, Step, packet, send};
use dope_quic::runtime::endpoint::Payload;
use dope_test::harness::observe::VecCellExt as _;
use dope_test::harness::signals::Gate;
use o3::buffer::pool;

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
    Packet,
    Pooled,
}

impl Sender {
    fn packet(&self, packet: Result<(SocketAddr, packet::Packet<'_, '_>), ReceiveError>) {
        self.observed
            .received
            .push(packet.map(|(addr, packet)| (addr, packet.len())));
        self.settled.hit();
    }

    fn send(&mut self, socket: Pin<&mut datagram::Socket<'_, KeyTag<0>, Payload<pool::Cursor>>>) {
        if let Some(payload) = self.pending.take()
            && let Err(rejected) = socket.queue_pooled(payload, self.addr)
        {
            self.observed.rejected.set(Some(rejected));
            self.settled.hit();
        }
    }

    fn settle(&self, done: send::Settlement<'_, '_, KeyTag<0>, Payload<pool::Cursor>>) {
        let (_, _, outcome, payload, _) = done.into_parts();
        let returned = match payload {
            send::Payload::Buffer(payload) => match payload.into_inner() {
                Payload::Retry(payload) => Ok(payload.into_storage()),
                Payload::Pooled(_) => Err(Returned::Pooled),
            },
            send::Payload::Owned(_) => Err(Returned::Owned),
            send::Payload::Packet(_) => Err(Returned::Packet),
        };
        self.observed.settlements.push((outcome, returned));
        self.settled.hit();
    }
}

#[pin_project::pin_project]
pub struct App<'d> {
    #[pin]
    pub socket: datagram::Socket<'d, KeyTag<0>, Payload<pool::Cursor>>,
    pub sender: Sender,
}

impl<'d> raw::Layout<'d> for App<'d> {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: the installed root retains the pinned socket and every submitted owner through finish.
unsafe impl<'d> raw::App<'d> for App<'d> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn dispatch<'event>(
        owner: Pin<&mut Self>,
        event: raw::Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<raw::Dispatch<'event, 'd, Self::Scope>> {
        let now = driver.driver_ref().clock().now();
        let mut this = owner.project();
        let received = match event.select() {
            Selected::RecvData(member) => {
                this.socket.as_mut().receive().data(member, &mut *driver)?
            }
            Selected::RecvEof(member) => this.socket.as_mut().receive().eof(member, &mut *driver)?,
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
            Selected::RecvFailed(member) => {
                this.socket.as_mut().receive().failed(member, &mut *driver)?
            }
            Selected::SendOwned(member) => {
                if let Some(done) = this.socket.settle(member, now)? {
                    this.sender.settle(done);
                }
                return ControlFlow::Continue(());
            }
            other => return ControlFlow::Break(other.into_dispatch()),
        };
        if let Some(packet) = received {
            this.sender.packet(packet);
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
            while let Some(done) = this.socket.as_mut().retire(turn.maint(), now) {
                this.sender.settle(done);
            }
            this.sender.send(this.socket.as_mut());
            this.socket.retry_stop(&mut *driver);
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
        view: raw::Progress<'_, '_, 'd>,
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
        target: driver::route::Erased<'d, driver::route::kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        if target.route() != KeyTag::<0>::ROUTE {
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
        let now = driver.driver_ref().clock().now();
        while let Some(done) = this.socket.as_mut().retire(turn.maint(), now) {
            this.sender.settle(done);
        }
    }

    fn finish(
        owner: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        proof: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        let mut this = owner.project();
        if proof.is_forced() || !this.socket.is_empty() {
            for done in this.socket.as_mut().finish_sends(proof) {
                this.sender.settle(done);
            }
        }
        this.socket.finish_receive(proof);
    }
}
