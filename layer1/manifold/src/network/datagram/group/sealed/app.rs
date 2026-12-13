use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        life::{self, finish},
        route::{self, Identity, kind},
        schedule, settings,
    },
    executor::{self, session::Permit},
    io::{
        datagram::ReceiveError,
        event::{Dispatch, Selected},
    },
};
use o3::base::cell::region;
use std::{ops::ControlFlow, pin::Pin};

use crate::{
    Reported,
    network::datagram::{
        group::{App, Handler, sealed::retire},
        send,
    },
};

unsafe impl<'d, ID: Identity, H: Handler<'d, ID>> executor::raw::App<'d> for App<'d, ID, H> {
    type Access = ();
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn dispatch<'event, 'i>(
        owner: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = Reported>>,
        _: Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        let mut this = owner.project();
        let sockets = this.sockets.as_mut();
        let received = match event.select() {
            Selected::RecvData(member) => sockets.receive(member, driver)?,
            Selected::RecvEof(member) => sockets.receive(member, driver)?,
            Selected::RecvCancelled(member) => sockets.receive(member, driver)?,
            Selected::RecvExhausted(member) => sockets.receive(member, driver)?,
            Selected::RecvStarved(member) => sockets.receive(member, driver)?,
            Selected::RecvFailed(member) => sockets.receive(member, driver)?,
            Selected::SendOwned(member) => {
                if let Some(outcome) = sockets.sender_mut().complete(member)? {
                    this.handler.sent(outcome);
                }
                return ControlFlow::Continue(());
            }
            other => return ControlFlow::Break(other.dispatch()),
        };
        if let Some((source, received)) = received {
            this.handler.packet(this.sockets.queue(), received, source);
        }
        ControlFlow::Continue(())
    }

    fn parked(
        owner: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) -> ControlFlow<()> {
        let mut this = owner.project();
        if !this.sockets.sender().is_accepting() {
            retire(this.sockets.as_mut(), this.handler, turn);
            this.sockets.retry_stop(driver);
        } else if let Err((source, cause)) = this.sockets.as_mut().submit(turn.app(), driver) {
            this.handler.packet(
                this.sockets.queue(),
                Err(ReceiveError::Submit(cause)),
                source,
            );
        }
        ControlFlow::Break(())
    }

    fn progress<const STOP: bool>(
        owner: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        owner.sockets.progress(&view.regions().0, state)
    }

    fn observed(
        owner: Pin<&mut Self>,
        target: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'_, 'd>,
        _: &mut region::Cells<region::Identity<'d, 1>>,
    ) -> ControlFlow<()> {
        owner.project().sockets.activate(target)
    }

    fn shutdown<'i>(
        owner: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        let mut this = owner.project();
        this.sockets.as_mut().stop(&mut *driver);
        retire(this.sockets, this.handler, turn);
    }

    fn finish(
        owner: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        proof: &mut finish::Finish<'_, 'd, impl Report<Event = Reported>>,
    ) {
        let mut this = owner.project();
        if proof.is_forced() || !this.sockets.sender().is_empty() {
            let mut sends = this.sockets.as_mut().sender_mut().finish(proof.split().0);
            while let Some(outcome) = sends.next_drop() {
                if matches!(outcome, send::Outcome::Submit(_)) {
                    this.handler.sent(outcome);
                }
            }
        }
        this.sockets.finish(proof);
    }
}
