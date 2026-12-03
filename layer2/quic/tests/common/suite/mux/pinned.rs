use dope_quic::conn::id;
use dope_quic::conn::scope::Access;
use dope_quic::runtime::mux::handler;
use dope_test::harness::observe::VecCellExt as _;
use std::{cell::Cell, marker::PhantomPinned, pin::Pin, ptr};

#[derive(Default)]
pub struct Counts {
    pub sites: Cell<Vec<*const ()>>,
    pub ready: Cell<Vec<u8>>,
    pub shutting: Cell<Vec<(u8, usize)>>,
    pub retired: Cell<Vec<(u8, usize)>>,
    pub bytes: Cell<Vec<Vec<u8>>>,
    pub created: Cell<usize>,
    pub certificates: Cell<usize>,
    pub causes: Cell<usize>,
}

pub struct Capture<'a> {
    counts: &'a Counts,
    _pin: PhantomPinned,
}

impl<'a> Capture<'a> {
    pub fn new(counts: &'a Counts) -> Self {
        Self {
            counts,
            _pin: PhantomPinned,
        }
    }

    fn observe(self: Pin<&mut Self>) {
        let this = self.as_ref().get_ref();
        this.counts.sites.push(ptr::from_ref(this).cast());
    }
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>, id::Driver<'d>> for Capture<'_> {
    type Connection = Cell<u8>;
    type Writable = handler::writable::Off;
    const ESTABLISHED: bool = true;
    const DATAGRAMS: bool = true;
    const CLOSING: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<Cell<u8>, handler::Rejected> {
        let counts = self.as_ref().get_ref().counts;
        self.observe();
        counts.created.set(counts.created.get() + 1);
        Ok(Cell::new(0))
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        application: &'scope mut Cell<u8>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
        _: dope::core::driver::schedule::clock::Moment<'d>,
    ) {
        let counts = self.as_ref().get_ref().counts;
        self.observe();
        counts.ready.push(application.replace(1));
    }

    fn datagram<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Cell<u8>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
        data: Vec<u8>,
        _: dope::core::driver::schedule::clock::Moment<'d>,
    ) {
        let counts = self.as_ref().get_ref().counts;
        counts.bytes.push(data);
        self.observe();
    }

    fn closing<'scope>(
        self: Pin<&'scope mut Self>,
        application: &'scope mut Cell<u8>,
        connection: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) {
        let counts = self.as_ref().get_ref().counts;
        self.observe();
        counts
            .causes
            .set(counts.causes.get() + usize::from(connection.view().close_reason().is_some()));
        counts
            .shutting
            .push((application.replace(2), counts.retired.len()));
    }

    fn close(
        self: Pin<&mut Self>,
        _: handler::Close<'_>,
        app: Cell<u8>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) {
        let counts = self.as_ref().get_ref().counts;
        self.observe();
        counts
            .retired
            .push((app.into_inner(), counts.shutting.len()));
    }
}

impl<'d, const ID: u8> dope_quic::stream::release::Sink<id::Handle<id::Driver<'d>, ID>>
    for Pin<&mut Capture<'_>>
{
    type Mode = o3::buffer::hold::evidence::Off;
}

impl<'d, 'peer, const ID: u8>
    dope_quic::conn::wire::ingress::events::Sink<
        id::Handle<id::Driver<'d>, ID>,
        &'peer std::net::SocketAddr,
    > for Pin<&mut Capture<'_>>
{
    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, ID>,
        _: &'peer std::net::SocketAddr,
        _: &rustls::Error,
    ) {
        let counts = self.as_ref().get_ref().counts;
        self.as_mut().observe();
        counts.certificates.set(counts.certificates.get() + 1);
    }
}
