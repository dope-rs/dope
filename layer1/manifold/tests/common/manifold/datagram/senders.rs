use std::{cell::Cell, marker::PhantomData, net::SocketAddr, ops::ControlFlow, pin::Pin};

use crate::common::manifold::datagram::{Error, receive};
use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        life::{self, finish},
        route::{self, KeyTag, kind},
        schedule, settings,
    },
    executor::{self, session::Permit},
    io::{datagram::ReceiveError, event::Dispatch},
};
use dope_manifold::network::datagram::{
    send,
    socket::{self, Event, Step},
};
use dope_test::harness::signals::LocalGateRef;
use o3::{
    base::{Either, cell::region},
    buffer::{bytes::bounded, pool},
};

type Body = Either<Either<Vec<u8>, bounded::Suffix>, pool::Cursor>;

#[pin_project::pin_project]
pub struct App<'a, 'd> {
    #[pin]
    pub socket: socket::State<'d, KeyTag<0>, Body>,
    pub pending: Option<Body>,
    pub returned: &'a Cell<Option<Body>>,
    pub error: &'a Cell<Option<Error>>,
    pub address: SocketAddr,
    pub gate: LocalGateRef<'a>,
}

impl<'d> executor::raw::Layout<'d> for App<'_, 'd> {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: this root owns its one socket and reclaims it after native quiescence.
unsafe impl<'d> executor::raw::App<'d> for App<'_, 'd> {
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
            Event::Receive(packet) => {
                this.error.set(Some(match packet {
                    Ok((_, packet)) => Error::Length(packet.len()),
                    Err(cause) => Error::Receive(cause),
                }));
                this.gate.hit();
            }
            Event::Send(member) => {
                if let Some((outcome, payload)) = this.socket.settle(member)? {
                    assert!(matches!(outcome, send::Outcome::Sent(_)));
                    let owner = send::Payload::take(payload).into_inner();
                    assert!(this.returned.replace(Some(owner)).is_none());
                    this.gate.hit();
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
            assert!(this.socket.sender().is_empty());
            this.socket.receive().retry_stop(&mut *driver);
            return ControlFlow::Break(());
        }
        for step in this.socket.as_mut().steps(turn.app()) {
            let result = match step {
                Step::Application => {
                    let Some(payload) = this.pending.take() else {
                        continue;
                    };
                    this.socket
                        .as_mut()
                        .sender_mut()
                        .queue_to(payload, *this.address)
                        .map(|_| ())
                        .map_err(|error| Error::Rejected(error.cause()))
                }
                Step::Receive => this
                    .socket
                    .as_mut()
                    .arm(turn.app(), &mut *driver)
                    .map_err(|error| Error::Receive(ReceiveError::Submit(error))),
                Step::Send => this
                    .socket
                    .as_mut()
                    .send(turn.app(), &mut *driver)
                    .map(|_| ())
                    .map_err(|error| Error::Receive(ReceiveError::Submit(error))),
            };
            if let Err(error) = result {
                this.error.set(Some(error));
                this.gate.hit();
                break;
            }
        }
        ControlFlow::Break(())
    }

    fn progress<const STOP: bool>(
        owner: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if owner.pending.is_some() {
            return ControlFlow::Break(());
        }
        owner.socket.progress(&view.regions().0, state)
    }

    fn observed(
        owner: Pin<&mut Self>,
        target: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'_, 'd>,
        _: &mut region::Cells<region::Identity<'d, 1>>,
    ) -> ControlFlow<()> {
        receive::activate(owner.project().socket.receive(), target)
    }

    fn shutdown<'i>(
        owner: Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        assert!(owner.socket.sender().is_empty());
        owner.project().socket.stop(&mut *driver);
    }

    fn finish(
        owner: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        proof: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        let mut this = owner.project();
        let mut sends = this.socket.as_mut().sender_mut().finish(proof.split().0);
        assert!(sends.next_drop().is_none());
        this.socket.receive().finish(proof);
    }
}
