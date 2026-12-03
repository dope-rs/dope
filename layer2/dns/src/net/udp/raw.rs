use dope::core::io::event::Dispatch;
use std::{marker::PhantomData, ops::ControlFlow, pin::Pin};

use dope::core::{
    driver::{self, life, route::Identity, schedule, settings},
    executor::raw,
    io::{self, datagram::ReceiveError, event::Selected},
};
use dope::manifold::network::datagram::Step;

use crate::{Report, net::udp::Udp};

impl<'life, 's, 'd: 'life, ID: Identity, const LANES: usize, const ADDRESSES: usize, R: Report>
    raw::Layout<'d> for Udp<'life, 's, 'd, ID, LANES, ADDRESSES, R>
{
    type Scope = PhantomData<ID>;
    type ParkPlan = ();
}

// SAFETY: stopped quiescence leaves only terminal send owners and the receive
// arm, both reclaimed directly by this root before its storage is released.
unsafe impl<
    'life,
    's,
    'd: 'life,
    ID: Identity,
    const LANES: usize,
    const ADDRESSES: usize,
    R: Report,
> dope::core::topology::lending::raw::Resume<'d> for Udp<'life, 's, 'd, ID, LANES, ADDRESSES, R>
{
}

// SAFETY: this root retains its exact socket through terminal completion and
// native quiescence; query storage and reports retain no native operation.
unsafe impl<
    'life,
    's,
    'd: 'life,
    ID: Identity,
    const LANES: usize,
    const ADDRESSES: usize,
    R: Report,
> raw::App<'d> for Udp<'life, 's, 'd, ID, LANES, ADDRESSES, R>
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn dispatch<'event>(
        mut owner: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let now = driver.driver_ref().clock().now();
        let mut this = owner.as_mut().project();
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
                if let Some((outcome, done)) = this.socket.settle(member)? {
                    Self::settle(this.db, outcome, done, now, driver.context().state_token());
                }
                return ControlFlow::Continue(());
            }
            other => return ControlFlow::Break(other.dispatch()),
        };
        if let Some(packet) = received {
            owner.packet(packet, now, driver.context().state_token());
        }
        ControlFlow::Continue(())
    }

    unsafe fn park<'app, 'driver, 'turn>(
        mut owner: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        let now = driver.driver_ref().clock().now();
        if !owner.socket.is_accepting() {
            let mut this = owner.as_mut().project();
            while let Some((_, outcome, done)) = this.socket.as_mut().retire(turn.maint()) {
                Self::settle(this.db, outcome, done, now, driver.context().state_token());
            }
            owner
                .as_mut()
                .send_requests(now, turn.app(), driver.context().state_token());
            owner.project().socket.retry_stop(&mut *driver);
            return;
        }
        let steps = owner.as_mut().project().socket.steps(turn.app());
        for step in steps {
            let result = match step {
                Step::Application => {
                    owner
                        .as_mut()
                        .send_requests(now, turn.app(), driver.context().state_token());
                    Ok(())
                }
                Step::Receive => {
                    // SAFETY: App retains this exact installed socket until finish.
                    unsafe {
                        owner
                            .as_mut()
                            .project()
                            .socket
                            .arm(turn.app(), &mut *driver)
                    }
                }
                Step::Send => {
                    let mut socket = owner.as_mut().project().socket;
                    loop {
                        // SAFETY: App retains all accepted send storage until terminal CQ or finish.
                        match unsafe { socket.as_mut().send(turn.app(), &mut *driver) } {
                            Ok(Some(_)) => {}
                            Ok(None) => break Ok(()),
                            Err(error) => break Err(error),
                        }
                    }
                }
            };
            if let Err(error) = result {
                owner.packet(
                    Err(ReceiveError::Submit(error)),
                    now,
                    driver.context().state_token(),
                );
                return;
            }
        }
    }

    fn progress<const STOP: bool>(
        owner: Pin<&Self>,
        view: raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let socket = owner.socket.progress(&view.regions().0, state);
        let runnable = owner
            .db
            .queries
            .has_udp(&view.regions().1, owner.pool.available());
        socket?;
        if runnable {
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
        if target.route() != ID::ROUTE {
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
        while let Some((_, outcome, done)) = this.socket.as_mut().retire(turn.maint()) {
            Self::settle(this.db, outcome, done, now, driver.context().state_token());
        }
    }

    fn finish(
        owner: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        proof: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        let mut this = owner.project();
        if proof.is_forced() || !this.socket.is_empty() {
            let mut sends = this.socket.as_mut().finish_sends(proof);
            let now = proof.clock().now();
            while let Some((_, outcome, done)) = sends.next() {
                Self::settle(this.db, outcome, done, now, proof.state_token());
            }
        }
        this.socket.finish_receive(proof);
    }
}
