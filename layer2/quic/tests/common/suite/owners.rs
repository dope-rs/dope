use crate::common::suite::drive::WAIT;
use crate::common::{recovery, runtime::Error};
use dope::core::{
    driver::schedule::clock,
    executor::{
        drive::clock::{Bound, Span},
        session,
    },
};
use dope::runtime::shutdown;
use dope_quic::runtime::mux::handler::Delivery;
use dope_quic::runtime::mux::{Disposition, handler::Change};
use dope_quic::{
    conn::{
        self, State, id,
        life::status::phase::Close,
        scope::Access,
        stream::{
            self, event,
            id::Identity,
            recv::{credit, hold},
        },
        wire::ingress::events,
    },
    errors::{self, Code},
    runtime::{
        Control,
        mux::{
            handler::{self, Handler, writable},
            router,
        },
    },
    stream::{Recv, release, send::admit},
    wire::stream::Id,
};
use o3::buffer::hold::{Charge, evidence};
use std::{net::SocketAddr, ops::ControlFlow, pin::Pin};

fn consume(tail: &mut &[u8], bytes: &[u8]) {
    assert_eq!(tail.split_off(..bytes.len()), Some(bytes));
}

pub(crate) fn readable<const DOMAIN: u8>(
    conn: &mut Access<'_, '_, DOMAIN, Vec<u8>>,
    expected: Id,
    tail: &mut &[u8],
) {
    while let Some(event) = conn.receiver().poll_event() {
        match event {
            event::Item::Readable { id } => {
                assert_eq!(id.id(), expected);
                while let (Some(held), _) = conn.receiver().hold_eof(id) {
                    consume(tail, held.as_ref());
                    held.release(conn);
                }
            }
            other => assert!(matches!(other, event::Item::Writable)),
        }
    }
}

pub(crate) fn try_drain<'conn, const DOMAIN: u8>(
    conn: &mut Access<'conn, '_, DOMAIN, Vec<u8>>,
    id: Id,
    tail: &mut &[u8],
) -> Result<Identity<'conn, 1>, stream::Error> {
    let recv = conn.registry().resolve_recv(id)?;
    while let Some(held) = conn.receiver().hold(recv) {
        let bytes = held.release(conn);
        assert!(!bytes.is_empty());
        consume(tail, &bytes);
    }
    Ok(recv)
}

pub(crate) fn try_detach<'conn>(
    conn: &mut Access<'conn, '_, 1, Vec<u8>>,
    id: Id,
    tail: &mut &[u8],
    held: &mut Vec<hold::Detached<Vec<u8>>>,
) -> Result<Identity<'conn, 1>, stream::Error> {
    let recv = conn.registry().resolve_recv(id)?;
    while let Some(value) = conn.receiver().hold(recv) {
        consume(tail, value.as_ref());
        held.push(value.detach(conn));
    }
    Ok(recv)
}

pub(crate) fn try_release(
    conn: &mut Access<'_, '_, 1, Vec<u8>>,
    held: Vec<hold::Detached<Vec<u8>>>,
    mut tail: &[u8],
) -> Result<(), hold::ErrorKind> {
    for value in held {
        let bytes = value.release(conn).map_err(|error| error.kind())?;
        consume(&mut tail, &bytes);
    }
    assert!(tail.is_empty());
    Ok(())
}

pub struct Capture<'a>(pub &'a mut Vec<(admit::Source, Charge, release::Cause)>);

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct Pair<'case: 'd, 'd> {
    #[pin]
    #[app(control)]
    pub server: crate::Host<'d, 0, &'case mut Events>,
    #[pin]
    #[app(control)]
    pub client: crate::Host<'d, 1, Capture<'case>>,
}

impl<'case: 'd, 'd> Control<'d> for Capture<'case> {
    type View<'step>
        = &'step Self
    where
        Self: 'step,
        'd: 'step;

    fn root<'step>(owner: Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        owner.into_ref().get_ref()
    }
}

impl<'case, 'd> Pair<'case, 'd> {
    pub fn until<R>(
        app: &mut session::App<'_, '_, 'd, Self, recovery::Teardown<2>, shutdown::Source>,
        client: id::Handle<id::Driver<'d>, 1>,
        bound: Bound<Span>,
        mut observe: impl for<'left, 'right> FnMut(
            Access<'left, 'd, 0, Vec<u8>>,
            Access<'right, 'd, 1, Vec<u8>>,
            &'left mut (
                Vec<hold::Detached<Vec<u8>>>,
                Vec<(Vec<u8>, credit::Detached<false>)>,
            ),
            &Capture<'case>,
            clock::Moment<'d>,
        ) -> ControlFlow<R>,
    ) -> Result<R, Error> {
        loop {
            let mut turn = app.turn(bound).map_err(Error::Drive)?;
            if let Some((mut peers, step)) = turn.step() {
                if matches!(&peers.server.handler().0, Some(Err(_))) {
                    return Err(Error::TerminalClose);
                }
                if let Some(other) = peers.server.sole() {
                    let now = step.now();
                    let result = {
                        let (capture, root) = peers.client.split();
                        peers.server.connections(now).run(other, |server| {
                            let (terminal, conn) = server.map_err(Error::Access)?;
                            router::Set::new(root, now.into_raw()).run(client, |client| {
                                let (_, sender) = client.map_err(Error::Access)?;
                                Ok::<_, Error>(observe(conn, sender, terminal, capture, now))
                            })
                        })
                    }?;
                    if let ControlFlow::Break(output) = result {
                        turn.finish().map_err(Error::Drive)?;
                        break Ok(output);
                    }
                }
            }
            turn.wait(bound, WAIT).map_err(Error::Drive)?;
        }
    }
}

impl release::Observer for Capture<'_> {
    type Mode = evidence::On;

    fn release(
        &mut self,
        _: (),
        [charge]: [Charge; 1],
        source: admit::Source,
        cause: release::Cause,
    ) {
        self.0.push((source, charge, cause));
    }
}

impl events::Sink for Capture<'_> {}

impl<'case: 'd, 'd> Handler<'d, 1, Vec<u8>, id::Driver<'d>> for Capture<'case> {
    type Connection = ();
    type Writable = writable::Off;
    const STREAMS: Delivery = Delivery::Pull;
    const CLOSING: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 1, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 1>,
    ) -> Result<Self::Connection, handler::Rejected> {
        Ok(())
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        conn: Access<'scope, 'd, 1, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 1>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        if let Change::Closing = change {
            assert!(matches!(
                conn.view().output().lifecycle.pending_close.as_ref(),
                Some(Close::LocalApplication {
                    error_code: code, reason,
                }) if code.get() == 401 && reason == b"expired"
            ));
        }
        Disposition::Accept
    }
}

impl<'case: 'd, 'd> release::Observer<id::Handle<id::Driver<'d>, 1>> for Pin<&mut Capture<'case>> {
    type Mode = evidence::On;

    fn release(
        &mut self,
        _: id::Handle<id::Driver<'d>, 1>,
        [charge]: [Charge; 1],
        source: admit::Source,
        cause: release::Cause,
    ) {
        self.as_mut().get_mut().0.push((source, charge, cause));
    }
}

impl<'case: 'd, 'd> events::Sink<id::Handle<id::Driver<'d>, 1>, &SocketAddr>
    for Pin<&mut Capture<'case>>
{
}

pub struct QueuedClose(pub Result<(), errors::Receive>);

impl<'d, B: Recv> Handler<'d, 0, B, id::Driver<'d>> for &mut QueuedClose {
    type Connection = ();
    type Writable = writable::Off;
    const STREAMS: Delivery = Delivery::Pull;
    const DATAGRAMS: Delivery = Delivery::Pull;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, B>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) -> Result<Self::Connection, handler::Rejected> {
        Ok(())
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        let outcome = &mut self.get_mut().0;
        if outcome.is_ok() {
            *outcome = Err(error);
        }
    }
}

impl<'d> release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&mut &mut QueuedClose> {
    type Mode = evidence::Off;
}

impl<'peer, 'd> events::Sink<id::Handle<id::Driver<'d>, 0>, &'peer SocketAddr>
    for Pin<&mut &mut QueuedClose>
{
}

pub struct Initial;

impl<'d> Handler<'d, 0, Vec<u8>, id::Driver<'d>> for Initial {
    type Connection = ();
    type Writable = writable::Off;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        mut conn: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) -> Result<Self::Connection, handler::Rejected> {
        conn.close(Code::ZERO, b"application detail".to_vec());
        assert_eq!(conn.view().output().lifecycle.state, State::Closing);
        Ok(())
    }
}

impl<'d> release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&mut Initial> {
    type Mode = evidence::Off;
}

impl<'peer, 'd> events::Sink<id::Handle<id::Driver<'d>, 0>, &'peer SocketAddr>
    for Pin<&mut Initial>
{
}

pub struct PeerClosing<'d> {
    pub handle: Option<id::Handle<id::Driver<'d>, 0>>,
    pub malformed: bool,
    pub errors: Vec<errors::Receive>,
}

impl<'d, B: Recv> Handler<'d, 0, B, id::Driver<'d>> for PeerClosing<'d> {
    type Connection = ();
    type Writable = writable::Off;
    const CLOSING: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, B>,
        handle: id::Handle<id::Driver<'d>, 0>,
    ) -> Result<Self::Connection, handler::Rejected> {
        self.get_mut().handle = Some(handle);
        Ok(())
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        conn: Access<'scope, 'd, 0, B>,
        _: id::Handle<id::Driver<'d>, 0>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        if let Change::Closing = change {
            let view = conn.view();
            if self.malformed {
                assert!(matches!(
                    view.output().lifecycle.pending_close.as_ref(),
                    Some(Close::LocalTransport(_))
                ));
            } else {
                assert!(matches!(
                    view.output().lifecycle.pending_close.as_ref(),
                    Some(Close::PeerTransport { error_code: code, frame_type, reason: Ok(reason) })
                        if code.get() == 7 && frame_type.get() == 6
                            && reason.as_slice() == [0x61; 4096]
                ));
                assert!(matches!(
                    view.output().lifecycle.state,
                    State::Draining | State::Closed
                ));
            }
        }
        Disposition::Accept
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut().errors.push(error);
    }
}

impl<'d> release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&mut PeerClosing<'d>> {
    type Mode = evidence::Off;
}

impl<'d> events::Sink<id::Handle<id::Driver<'d>, 0>, &SocketAddr> for Pin<&mut PeerClosing<'d>> {}

pub struct Events(pub Option<Result<(), Error>>);

impl<'d> Handler<'d, 0, Vec<u8>, id::Driver<'d>> for &mut Events {
    type Connection = (
        Vec<hold::Detached<Vec<u8>>>,
        Vec<(Vec<u8>, credit::Detached<false>)>,
    );
    type Writable = writable::Off;
    const STREAMS: Delivery = Delivery::Pull;
    const CLOSING: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) -> Result<Self::Connection, handler::Rejected> {
        Ok((Vec::new(), Vec::new()))
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        terminal: &'scope mut Self::Connection,
        mut conn: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        if let Change::Closing = change {
            conn.close(Code::ZERO, Vec::new());
            let mut result: Result<(&[u8], &[u8]), Error> =
                match conn.view().output().lifecycle.pending_close.as_ref() {
                    Some(Close::PeerApplication {
                        error_code: code,
                        reason: Ok(reason),
                    }) if code.get() == 401 && reason == b"expired" => Ok((b"held", b"credit")),
                    Some(Close::LocalTransport(code)) if code.get() == 0x6 => Ok((b"held!", b"")),
                    _ => Err(Error::TerminalClose),
                };
            let mut read = 0;
            for held in terminal.0.drain(..) {
                let data = match held.release(&mut conn) {
                    Ok(data) => data,
                    Err(error) => {
                        if result.is_ok() {
                            result = Err(Error::Release(error.kind()));
                        }
                        drop(error.into_inner());
                        continue;
                    }
                };
                let end = read + data.len();
                if let Ok((expected, _)) = &result
                    && expected.get(read..end) != Some(data.as_slice())
                {
                    result = Err(Error::TerminalClose);
                }
                read = end;
            }
            if let Ok((expected, _)) = &result
                && read != expected.len()
            {
                result = Err(Error::TerminalClose);
            }
            let mut read = 0;
            for (data, credit) in terminal.1.drain(..) {
                let end = read + data.len();
                if let Ok((_, expected)) = &result
                    && expected.get(read..end) != Some(data.as_slice())
                {
                    result = Err(Error::TerminalClose);
                }
                if let Err(error) = credit.release(&mut conn) {
                    if result.is_ok() {
                        result = Err(Error::Release(error.kind()));
                    }
                    drop(error.into_inner());
                }
                read = end;
            }
            if let Ok((_, expected)) = &result
                && read != expected.len()
            {
                result = Err(Error::TerminalClose);
            }
            let outcome = &mut self.get_mut().0;
            if !matches!(outcome, Some(Err(_))) {
                *outcome = Some(result.map(|_| ()));
            }
        }
        Disposition::Accept
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        if !matches!(error, errors::Receive::Packet(conn::Error::FinalSize)) {
            let outcome = &mut self.get_mut().0;
            if !matches!(outcome, Some(Err(_))) {
                *outcome = Some(Err(Error::Receive(error)));
            }
        }
    }
}

impl<'d> release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&mut &mut Events> {
    type Mode = evidence::Off;
}

impl<'peer, 'd> events::Sink<id::Handle<id::Driver<'d>, 0>, &'peer SocketAddr>
    for Pin<&mut &mut Events>
{
}
