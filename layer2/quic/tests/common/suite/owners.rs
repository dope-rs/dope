use dope_quic::conn::wire::ingress::events;
use dope_quic::conn::{State, id, life::status::phase::Close, scope::Access};
use dope_quic::errors::Code;
use dope_quic::errors::SendFailure;
use dope_quic::proto::datagram::Packet;
use dope_quic::runtime::mux::handler::Handler;
use dope_quic::stream::{release, send::admit};
use o3::buffer::hold::{self, evidence};
use std::{net::SocketAddr, pin::Pin};

pub fn rejection<'a>(failure: &'a SendFailure<Packet<'_>>) -> SendFailure<&'a [u8]> {
    match failure {
        SendFailure::Admission(packet, cause) => {
            SendFailure::Admission(packet.payload(), cause.clone())
        }
        SendFailure::Closed(packet) => SendFailure::Closed(packet.payload()),
        SendFailure::Full(packet) => SendFailure::Full(packet.payload()),
        SendFailure::TooLarge(packet) => SendFailure::TooLarge(packet.payload()),
        SendFailure::Unsupported(packet) => SendFailure::Unsupported(packet.payload()),
        SendFailure::Crypto(cause) => SendFailure::Crypto(cause.clone()),
    }
}

pub struct Capture<'a>(pub &'a mut Vec<(admit::Source, hold::Charge, release::Cause)>);

impl release::Sink for Capture<'_> {
    type Mode = evidence::On;

    fn release(
        &mut self,
        _: (),
        charge: hold::Charge,
        source: admit::Source,
        cause: release::Cause,
    ) {
        self.0.push((source, charge, cause));
    }
}

impl events::Sink for Capture<'_> {}

impl<'case: 'd, 'd>
    dope_quic::runtime::mux::handler::Handler<'d, 1, Vec<u8>, dope_quic::conn::id::Driver<'d>>
    for Capture<'case>
{
    type Connection = ();
    type Writable = dope_quic::runtime::mux::handler::writable::Off;
    const PULL_STREAMS: bool = true;
    const CLOSING: bool = true;

    fn create<'scope>(
        self: std::pin::Pin<&'scope mut Self>,
        _connection: dope_quic::conn::scope::Access<'scope, 'd, 1, Vec<u8>>,
        _handle: dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 1>,
    ) -> Option<Self::Connection> {
        Some(())
    }

    fn closing<'scope>(
        self: std::pin::Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        connection: dope_quic::conn::scope::Access<'scope, 'd, 1, Vec<u8>>,
        _: dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 1>,
    ) {
        assert!(matches!(
            connection.view().close_reason(),
            Some(dope_quic::conn::life::status::phase::Close::LocalApplication {
                error_code, reason,
            }) if error_code.get() == 401 && reason == b"expired"
        ));
    }
}

impl<'h, 'case: 'd, 'd>
    release::Sink<dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 1>>
    for std::pin::Pin<&'h mut Capture<'case>>
{
    type Mode = evidence::On;

    fn release(
        &mut self,
        _: dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 1>,
        charge: hold::Charge,
        source: admit::Source,
        cause: release::Cause,
    ) {
        self.as_mut().get_mut().0.push((source, charge, cause));
    }
}

impl<'h, 'peer, 'case: 'd, 'd>
    events::Sink<
        dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 1>,
        &'peer std::net::SocketAddr,
    > for std::pin::Pin<&'h mut Capture<'case>>
{
}

pub struct QueuedClose(pub Result<(), dope_quic::errors::Receive>);

impl<'d> Handler<'d, 0, Vec<u8>, id::Driver<'d>> for &mut QueuedClose {
    type Connection = ();
    type Writable = dope_quic::runtime::mux::handler::writable::Off;
    const PULL_STREAMS: bool = true;
    const PULL_DATAGRAMS: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) -> Option<Self::Connection> {
        Some(())
    }

    fn packet_error(
        self: Pin<&mut Self>,
        _: SocketAddr,
        error: dope_quic::errors::Receive,
        _: usize,
    ) {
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

pub struct InitialClosing;

impl<'d> dope_quic::runtime::mux::handler::Handler<'d, 0, Vec<u8>, dope_quic::conn::id::Driver<'d>>
    for InitialClosing
{
    type Connection = ();
    type Writable = dope_quic::runtime::mux::handler::writable::Off;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        mut connection: dope_quic::conn::scope::Access<'scope, 'd, 0, Vec<u8>>,
        _: dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>,
    ) -> Option<Self::Connection> {
        connection.close(Code::ZERO, b"application detail".to_vec());
        assert_eq!(connection.view().state(), State::Closing);
        Some(())
    }
}

impl<'h, 'd>
    dope_quic::stream::release::Sink<
        dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>,
    > for Pin<&'h mut InitialClosing>
{
    type Mode = o3::buffer::hold::evidence::Off;
}

impl<'h, 'peer, 'd>
    dope_quic::conn::wire::ingress::events::Sink<
        dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>,
        &'peer std::net::SocketAddr,
    > for Pin<&'h mut InitialClosing>
{
}

pub struct PeerClosing<'d> {
    pub handle: Option<dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>>,
    pub malformed: bool,
    pub errors: Vec<dope_quic::errors::Receive>,
}

impl<'d> dope_quic::runtime::mux::handler::Handler<'d, 0, Vec<u8>, dope_quic::conn::id::Driver<'d>>
    for PeerClosing<'d>
{
    type Connection = ();
    type Writable = dope_quic::runtime::mux::handler::writable::Off;
    const CLOSING: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: dope_quic::conn::scope::Access<'scope, 'd, 0, Vec<u8>>,
        handle: dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>,
    ) -> Option<Self::Connection> {
        self.get_mut().handle = Some(handle);
        Some(())
    }

    fn closing<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        connection: dope_quic::conn::scope::Access<'scope, 'd, 0, Vec<u8>>,
        _: dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>,
    ) {
        let view = connection.view();
        if self.malformed {
            assert!(matches!(
                view.close_reason(),
                Some(Close::LocalTransport(_))
            ));
        } else {
            assert!(matches!(
                view.close_reason(),
                Some(Close::PeerTransport { error_code, frame_type, reason: Ok(reason) })
                    if error_code.get() == 7 && frame_type.get() == 6
                        && reason.as_slice() == [0x61; 4096]
            ));
            assert!(matches!(view.state(), State::Draining | State::Closed));
        }
    }

    fn packet_error(
        self: Pin<&mut Self>,
        _: std::net::SocketAddr,
        error: dope_quic::errors::Receive,
        _: usize,
    ) {
        self.get_mut().errors.push(error);
    }
}

impl<'h, 'd>
    dope_quic::stream::release::Sink<
        dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>,
    > for Pin<&'h mut PeerClosing<'d>>
{
    type Mode = o3::buffer::hold::evidence::Off;
}

impl<'h, 'peer, 'd>
    dope_quic::conn::wire::ingress::events::Sink<
        dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>,
        &'peer std::net::SocketAddr,
    > for Pin<&'h mut PeerClosing<'d>>
{
}

pub struct Events(pub Result<Option<()>, crate::common::runtime::Error>);

impl<'d> Handler<'d, 0, Vec<u8>, id::Driver<'d>> for &mut Events {
    type Connection = (
        Vec<dope_quic::conn::stream::recv::hold::Detached<Vec<u8>>>,
        Vec<(
            Vec<u8>,
            dope_quic::conn::stream::recv::credit::Detached<
                dope_quic::conn::stream::recv::credit::Local,
            >,
        )>,
    );
    type Writable = dope_quic::runtime::mux::handler::writable::Off;
    const PULL_STREAMS: bool = true;
    const CLOSING: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) -> Option<Self::Connection> {
        Some((Vec::new(), Vec::new()))
    }

    fn closing<'scope>(
        self: Pin<&'scope mut Self>,
        terminal: &'scope mut Self::Connection,
        mut connection: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) {
        use crate::common::runtime::Error;
        connection.close(Code::ZERO, Vec::new());
        let mut result: Result<(&[u8], &[u8]), Error> = match connection.view().close_reason() {
            Some(Close::PeerApplication {
                error_code,
                reason: Ok(reason),
            }) if error_code.get() == 401 && reason == b"expired" => Ok((b"held", b"credit")),
            Some(Close::LocalTransport(code)) if code.get() == 0x6 => Ok((b"held!", b"")),
            _ => Err(Error::TerminalClose),
        };
        let mut read = 0;
        for held in terminal.0.drain(..) {
            let data = match held.release(&mut connection) {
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
            if let Err(error) = credit.release(&mut connection) {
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
        if outcome.is_ok() {
            *outcome = result.map(|_| Some(()));
        }
    }

    fn packet_error(
        self: Pin<&mut Self>,
        _: SocketAddr,
        error: dope_quic::errors::Receive,
        _: usize,
    ) {
        if !matches!(
            error,
            dope_quic::errors::Receive::Packet(dope_quic::conn::Error::FinalSize)
        ) {
            let outcome = &mut self.get_mut().0;
            if outcome.is_ok() {
                *outcome = Err(crate::common::runtime::Error::Receive(error));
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
