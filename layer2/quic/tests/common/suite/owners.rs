use crate::common::runtime::Error;
use dope_quic::{
    conn::{
        self, State, id,
        life::status::phase::Close,
        scope::Access,
        stream::recv::{credit, hold},
        wire::ingress::events,
    },
    errors::{self, Code},
    runtime::mux::handler::{self, Handler, writable},
    stream::{self, release, send::admit},
};
use o3::buffer::hold::{Charge, evidence};
use std::{net::SocketAddr, pin::Pin};

pub struct Capture<'a>(pub &'a mut Vec<(admit::Source, Charge, release::Cause)>);

impl release::Sink for Capture<'_> {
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
    const PULL_STREAMS: bool = true;
    const CLOSING: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 1, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 1>,
    ) -> Result<Self::Connection, handler::Rejected> {
        Ok(())
    }

    fn closing<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        conn: Access<'scope, 'd, 1, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 1>,
    ) {
        assert!(matches!(
            conn.view().close_reason(),
            Some(Close::LocalApplication {
                error_code: code, reason,
            }) if code.get() == 401 && reason == b"expired"
        ));
    }
}

impl<'h, 'case: 'd, 'd> release::Sink<id::Handle<id::Driver<'d>, 1>>
    for Pin<&'h mut Capture<'case>>
{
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

impl<'h, 'peer, 'case: 'd, 'd> events::Sink<id::Handle<id::Driver<'d>, 1>, &'peer SocketAddr>
    for Pin<&'h mut Capture<'case>>
{
}

pub struct QueuedClose(pub Result<(), errors::Receive>);

impl<'d, B: stream::Recv> Handler<'d, 0, B, id::Driver<'d>> for &mut QueuedClose {
    type Connection = ();
    type Writable = writable::Off;
    const PULL_STREAMS: bool = true;
    const PULL_DATAGRAMS: bool = true;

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

impl<'h, 'events, 'd> release::Sink<id::Handle<id::Driver<'d>, 0>>
    for Pin<&'h mut &'events mut QueuedClose>
{
    type Mode = evidence::Off;
}

impl<'h, 'events, 'peer, 'd> events::Sink<id::Handle<id::Driver<'d>, 0>, &'peer SocketAddr>
    for Pin<&'h mut &'events mut QueuedClose>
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
        assert_eq!(conn.view().state(), State::Closing);
        Ok(())
    }
}

impl<'h, 'd> release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&'h mut Initial> {
    type Mode = evidence::Off;
}

impl<'h, 'peer, 'd> events::Sink<id::Handle<id::Driver<'d>, 0>, &'peer SocketAddr>
    for Pin<&'h mut Initial>
{
}

pub struct PeerClosing<'d> {
    pub handle: Option<id::Handle<id::Driver<'d>, 0>>,
    pub malformed: bool,
    pub errors: Vec<errors::Receive>,
}

impl<'d, B: stream::Recv> Handler<'d, 0, B, id::Driver<'d>> for PeerClosing<'d> {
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

    fn closing<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        conn: Access<'scope, 'd, 0, B>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) {
        let view = conn.view();
        if self.malformed {
            assert!(matches!(
                view.close_reason(),
                Some(Close::LocalTransport(_))
            ));
        } else {
            assert!(matches!(
                view.close_reason(),
                Some(Close::PeerTransport { error_code: code, frame_type, reason: Ok(reason) })
                    if code.get() == 7 && frame_type.get() == 6
                        && reason.as_slice() == [0x61; 4096]
            ));
            assert!(matches!(view.state(), State::Draining | State::Closed));
        }
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut().errors.push(error);
    }
}

impl<'h, 'd> release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&'h mut PeerClosing<'d>> {
    type Mode = evidence::Off;
}

impl<'h, 'peer, 'd> events::Sink<id::Handle<id::Driver<'d>, 0>, &'peer SocketAddr>
    for Pin<&'h mut PeerClosing<'d>>
{
}

pub struct Events(pub Option<Result<(), Error>>);

impl<'d> Handler<'d, 0, Vec<u8>, id::Driver<'d>> for &mut Events {
    type Connection = (
        Vec<hold::Detached<Vec<u8>>>,
        Vec<(Vec<u8>, credit::Detached<credit::Local>)>,
    );
    type Writable = writable::Off;
    const PULL_STREAMS: bool = true;
    const CLOSING: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) -> Result<Self::Connection, handler::Rejected> {
        Ok((Vec::new(), Vec::new()))
    }

    fn closing<'scope>(
        self: Pin<&'scope mut Self>,
        terminal: &'scope mut Self::Connection,
        mut conn: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) {
        conn.close(Code::ZERO, Vec::new());
        let mut result: Result<(&[u8], &[u8]), Error> = match conn.view().close_reason() {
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

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        if !matches!(error, errors::Receive::Packet(conn::Error::FinalSize)) {
            let outcome = &mut self.get_mut().0;
            if !matches!(outcome, Some(Err(_))) {
                *outcome = Some(Err(Error::Receive(error)));
            }
        }
    }
}

impl<'h, 'events, 'd> release::Sink<id::Handle<id::Driver<'d>, 0>>
    for Pin<&'h mut &'events mut Events>
{
    type Mode = evidence::Off;
}

impl<'h, 'events, 'peer, 'd> events::Sink<id::Handle<id::Driver<'d>, 0>, &'peer SocketAddr>
    for Pin<&'h mut &'events mut Events>
{
}
