use dope_core::io::event::Dispatch;
use std::{
    marker::PhantomData,
    net::{Ipv4Addr, SocketAddr},
    num::NonZero,
    ops::ControlFlow,
    pin::Pin,
};

use dope_core::{
    dope_sys::io::socket::msg::source,
    driver::{
        self, life,
        route::{KeyTag, Tag},
        schedule, settings,
    },
    executor::raw,
    io::{
        self,
        datagram::{Payload, ReceiveError, source::Source},
        event::Selected,
    },
};
use dope_manifold::network::datagram::{self, Prepared, Socket, Step, send};
use dope_test::harness::{
    peer::{self, udp},
    signals::Gate,
};
use o3::buffer::bytes::bounded;

use dope_manifold::app::creation;

pub struct Collected {
    pub source: SocketAddr,
    pub bytes: Vec<u8>,
}

#[derive(Debug)]
pub enum Collect {
    Io(peer::Error),
    Source {
        expected: SocketAddr,
        actual: SocketAddr,
    },
}

pub fn selected_source(peer: SocketAddr) -> Result<Source, source::Error> {
    Source::try_new((Ipv4Addr::LOCALHOST, 0).into(), peer)
}

type Pending<A> = (Vec<u8>, Option<NonZero<u16>>, A);

pub struct State<M: send::Segmented = send::Plain> {
    pub queued: Gate,
    pub received: Gate,
    pub(crate) pending: Option<Pending<M::Address>>,
}

pub struct Busy {
    pub addr: SocketAddr,
    pub pending: [Option<Vec<u8>>; 3],
    pub next: usize,
    pub handled: Gate,
    pub received: Gate,
    pub settled: Gate,
    pub rejected: Gate,
}

pub fn collect(socket: &udp::Socket<'_>, count: NonZero<usize>) -> Result<Collected, Collect> {
    let mut got = Vec::new();
    let mut buf = [0u8; 2048];
    let (received, source) = socket.recv_from(&mut buf).map_err(Collect::Io)?;
    got.extend_from_slice(&buf[..received]);
    for _ in 1..count.get() {
        let (received, current) = socket.recv_from(&mut buf).map_err(Collect::Io)?;
        if current != source {
            return Err(Collect::Source {
                expected: source,
                actual: current,
            });
        }
        got.extend_from_slice(&buf[..received]);
    }
    Ok(Collected { source, bytes: got })
}

#[pin_project::pin_project]
pub struct Sender<'d, M: send::Segmented> {
    #[pin]
    socket: Socket<'d, KeyTag<0>, Vec<u8>, M>,
    state: State<M>,
}

impl<'d, M: send::Segmented> Sender<'d, M> {
    pub fn bind(
        prepared: Prepared<'d, KeyTag<0>, Vec<u8>, M>,
        address: SocketAddr,
        state: State<M>,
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

impl<'d, M: send::Segmented> raw::Layout<'d> for Sender<'d, M> {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: the same pinned socket retains all submitted owners through finish.
unsafe impl<'d, M: send::Segmented> dope_core::topology::lending::raw::Resume<'d> for Sender<'d, M> where
    M::Address: Copy
{
}

// SAFETY: this root owns its one socket and reclaims it after native quiescence.
unsafe impl<'d, M: send::Segmented> raw::App<'d> for Sender<'d, M>
where
    M::Address: Copy,
{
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
            Selected::SendOwned(member) => return this.socket.release(member),
            other => return ControlFlow::Break(other.dispatch()),
        };
        if let Some(received) = received {
            this.state.packet(received);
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
        let mut this = owner.project();
        if !this.socket.is_accepting() {
            while this.socket.as_mut().retire_drop(turn.maint()).is_some() {}
            this.socket.as_mut().retry_stop(&mut *driver);
        }
        for step in this.socket.as_mut().steps(turn.app()) {
            let result = match step {
                Step::Application => {
                    this.state.produce(this.socket.as_mut());
                    Ok(())
                }
                Step::Receive => {
                    // SAFETY: the installed root keeps this exact socket pinned through finish.
                    unsafe { this.socket.as_mut().arm(turn.app(), &mut *driver) }
                }
                Step::Send => loop {
                    // SAFETY: this socket retains accepted payloads through terminal CQ or finish.
                    match unsafe { this.socket.as_mut().send(turn.app(), &mut *driver) } {
                        Ok(Some(_)) => {}
                        Ok(None) => break Ok(()),
                        Err(error) => break Err(error),
                    }
                },
            };
            if let Err(error) = result {
                this.state.packet(Err(ReceiveError::Submit(error)));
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
        if owner.state.pending.is_some() {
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
        while this.socket.as_mut().retire_drop(turn.maint()).is_some() {}
    }

    fn finish(
        owner: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        proof: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        let mut this = owner.project();
        let mut sends = this.socket.as_mut().finish_sends(proof);
        while sends.next_drop().is_some() {}
        drop(sends);
        this.socket.finish_receive(proof);
    }
}

impl<M: send::Segmented> State<M>
where
    M::Address: Copy,
{
    fn packet<'d>(
        &mut self,
        received: Result<(SocketAddr, datagram::packet::Packet<'_, 'd>), ReceiveError>,
    ) {
        received.expect("receive a valid datagram");
        self.received.hit();
    }

    fn produce<'d>(&mut self, mut socket: Pin<&mut Socket<'d, KeyTag<0>, Vec<u8>, M>>) {
        let this = self;
        let Some((payload, size, address)) = this.pending.take() else {
            return;
        };
        let retry = payload.clone();
        let original = retry.as_ptr();
        let (payload, size) = match size {
            Some(size) if datagram::GSO_LIMITS.is_none() => {
                let owner = payload.as_ptr();
                let (payload, cause) = Payload::try_gso(payload, size)
                    .err()
                    .expect("GSO is unavailable")
                    .into_parts();
                assert_eq!(cause, io::datagram::GsoError::Unavailable);
                assert_eq!(payload.as_ptr(), owner);
                assert_eq!(payload, retry);
                (payload, None)
            }
            _ => (payload, size),
        };
        let (payload, retry) = match size {
            Some(size) => (
                Payload::try_gso(payload, size)
                    .map_err(o3::mem::Rejected::discard)
                    .expect("admitted GSO shape"),
                Payload::try_gso(retry, size)
                    .map_err(o3::mem::Rejected::discard)
                    .expect("admitted GSO shape"),
            ),
            None => (
                Payload::from(
                    bounded::Value::try_new(payload)
                        .map_err(|rejected| rejected.into_parts().1)
                        .expect("signed extent"),
                ),
                Payload::from(
                    bounded::Value::try_new(retry)
                        .map_err(|rejected| rejected.into_parts().1)
                        .expect("signed extent"),
                ),
            ),
        };
        let count = retry.packet_count();
        socket
            .as_mut()
            .queue_payload(payload, address)
            .map_err(|error| error.cause())
            .expect("empty send queue");
        let (returned, cause) = socket
            .queue_payload(retry, address)
            .err()
            .expect("one pending send fills the queue")
            .into_parts();
        assert_eq!(cause, datagram::RejectCause::QueueFull);
        assert_eq!(
            returned.as_ref().as_ptr(),
            original,
            "rejection preserves its owner"
        );
        assert_eq!(returned.segment_size(), size);
        assert_eq!(returned.packet_count(), count);
        this.queued.hit();
    }
}
