use std::pin::Pin;

use dope_quic::conn::{id, scope::Access};
use dope_quic::runtime::mux::handler;

pub struct Reject<'d> {
    pub attempts: Vec<id::Handle<id::Driver<'d>, 0>>,
    pub closed: Vec<(id::Handle<id::Driver<'d>, 0>, Vec<u8>)>,
    pub certificates: usize,
}

impl<'d> handler::Handler<'d, 0, Vec<u8>, id::Driver<'d>> for Reject<'d> {
    type Connection = Vec<u8>;
    type Writable = handler::writable::Off;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, 0>,
    ) -> Result<Self::Connection, handler::Rejected> {
        let this = self.get_mut();
        this.attempts.push(handle);
        if this.attempts.len() == 1 {
            Err(handler::Rejected)
        } else {
            Ok(b"connection".to_vec())
        }
    }

    fn packet_error(
        self: Pin<&mut Self>,
        _: std::net::SocketAddr,
        error: dope_quic::errors::Receive,
        _: usize,
    ) {
        assert!(
            matches!(error, dope_quic::errors::Receive::ApplicationRejected),
            "{error:?}"
        );
    }

    fn close(
        self: Pin<&mut Self>,
        _: handler::Close<'_>,
        connection: Self::Connection,
        handle: id::Handle<id::Driver<'d>, 0>,
    ) {
        self.get_mut().closed.push((handle, connection));
    }
}

impl<'d> dope_quic::stream::release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&mut Reject<'d>> {
    type Mode = o3::buffer::hold::evidence::Off;
}

impl<'peer, 'd>
    dope_quic::conn::wire::ingress::events::Sink<
        id::Handle<id::Driver<'d>, 0>,
        &'peer std::net::SocketAddr,
    > for Pin<&mut Reject<'d>>
{
    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, 0>,
        _: &'peer std::net::SocketAddr,
        _: &rustls::Error,
    ) {
        self.certificates += 1;
    }
}
