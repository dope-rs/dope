use dope_quic::conn::{id, scope::Access};
use dope_quic::errors;
use dope_quic::runtime::mux::handler;
use dope_quic::runtime::mux::handler::{Observe, SocketEvent};
use dope_quic::{conn::wire::ingress::events, runtime::mux::handler::writable, stream::release};
use o3::buffer::hold::evidence;
use std::pin::Pin;

pub struct Reject<'d> {
    pub attempts: Vec<id::Handle<id::Driver<'d>, 0>>,
    pub closed: Vec<(id::Handle<id::Driver<'d>, 0>, Vec<u8>)>,
    pub certificates: usize,
}

impl<'d> handler::Handler<'d, 0, Vec<u8>, id::Driver<'d>> for Reject<'d> {
    type Connection = Vec<u8>;
    type Writable = writable::Off;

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

    fn close(
        self: Pin<&mut Self>,
        _: handler::Close<'_>,
        conn: Self::Connection,
        handle: id::Handle<id::Driver<'d>, 0>,
    ) {
        self.get_mut().closed.push((handle, conn));
    }

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, 0>>> {
        matches!(interest, handler::Interest::Transport).then_some(self)
    }
}

impl<'event, 'd> Observe<SocketEvent<'event, id::Driver<'d>, 0>> for Pin<&mut Reject<'d>> {
    fn observe(self, event: SocketEvent<'event, id::Driver<'d>, 0>) {
        match event {
            SocketEvent::Packet(_, error, _) => {
                assert!(
                    matches!(error, errors::Receive::ApplicationRejected),
                    "{error:?}"
                );
            }
            _ => {}
        }
    }
}

impl<'d> release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&mut Reject<'d>> {
    type Mode = evidence::Off;
}

impl<'d, I, P> events::Certificate<I, P> for Pin<&mut Reject<'d>> {
    fn certificate(&mut self, _: I, _: P, _: &rustls::Error) {
        self.certificates += 1;
    }
}
