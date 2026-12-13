use dope::{
    core::driver::{route::KeyTag, schedule::clock},
    manifold::network::datagram::send::{Outcome, Owner},
};
use dope_quic::{
    conn::{
        id,
        scope::Access,
        stream::{self, Error, Event, SendOutcome},
        wire::ingress::events,
    },
    errors::{self, detail::Diagnostic},
    runtime::mux::{
        Disposition,
        handler::{self, Change, Interest, Observe, SocketEvent, writable},
    },
    stream::{
        release,
        send::{self, admit},
    },
    wire::stream::Id,
};
use o3::{
    base::Zero,
    buffer::{
        hold::{self, evidence},
        resident, storage,
    },
};
use std::{net::SocketAddr, pin::Pin};

pub const PAYLOAD: &[u8] = b"retained until forced finalization";

#[derive(Debug)]
pub enum Unexpected {
    Certificate(rustls::Error),
    Receive(errors::Receive),
    Diagnostic(Diagnostic),
    Datagram,
    Stream(Id),
    StreamEvent,
    Payload(Zero),
    Open(Error),
    Allocate(storage::AllocError),
}

#[derive(Default)]
pub(crate) struct Pending<'d, const ID: u8>(Vec<(Owner<'d, KeyTag<ID>>, SocketAddr, usize)>);

impl<'d, const ID: u8> Pending<'d, ID> {
    pub(crate) fn new(cap: usize) -> Self {
        Self(Vec::with_capacity(cap))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn observe(&mut self, event: &SocketEvent<'_, id::Driver<'d>, ID>) {
        match event {
            SocketEvent::Accepted(_, queued, to, bytes, _) => {
                let owner = Owner::Queued(*queued);
                assert!(!self.0.iter().any(|entry| entry.0 == owner));
                self.0.push((owner, *to, *bytes));
            }
            SocketEvent::Transferred(_, queued, flight) => {
                let owner = Owner::Flight(*flight);
                let mut found = None;
                for entry in &mut self.0 {
                    assert!(entry.0 != owner);
                    if entry.0 == Owner::Queued(*queued) {
                        found = Some(entry);
                    }
                }
                let Some(entry) = found else {
                    unreachable!("unaccepted");
                };
                entry.0 = owner;
            }
            SocketEvent::Settled(_, owner, to, outcome, payload, _) => {
                let Some(index) = self.0.iter().position(|entry| entry.0 == *owner) else {
                    unreachable!("settlement");
                };
                let (_, dst, bytes) = self.0.swap_remove(index);
                assert_eq!((*to, payload.len()), (dst, bytes));
                match (owner, outcome) {
                    (Owner::Flight(_), Outcome::Sent(sent)) => assert_eq!(sent.into_raw(), bytes),
                    (_, Outcome::Shutdown) => {}
                    _ => unreachable!("send"),
                }
            }
            SocketEvent::Transmit(..) | SocketEvent::Receive(..) | SocketEvent::Rejected(..) => {
                unreachable!("socket");
            }
            _ => {}
        }
    }
}

#[derive(Default)]
pub struct Observed<'d, const ID: u8> {
    pending: Pending<'d, ID>,
    ready: bool,
    pub sent: bool,
    pub closed: bool,
    pub released: Option<(admit::Source, hold::Charge, release::Cause)>,
    pub unexpected: Option<Unexpected>,
}

impl<const ID: u8> Observed<'_, ID> {
    pub fn is_drained(&self) -> bool {
        self.ready && self.pending.is_empty()
    }
}

fn retain<const ID: u8>(mut conn: Access<'_, '_, ID, Vec<u8>>) -> Result<(), Unexpected> {
    let stream = conn.sender().open_bidi().map_err(Unexpected::Open)?;
    let payload = storage::Shared::try_copy(PAYLOAD).map_err(Unexpected::Allocate)?;
    let payload = storage::NonEmpty::try_new(storage::Shared::<resident::State<'_>>::from(payload))
        .map_err(|rejected| Unexpected::Payload(rejected.into_parts().1))?;
    assert!(matches!(
        conn.sender()
            .try_send(stream.send(), send::Buffer::Retained(payload.into())),
        SendOutcome::Accepted
    ));
    Ok(())
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>> for &mut Observed<'d, ID> {
    type Connection = ();
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<(), handler::Rejected> {
        Ok(())
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        conn: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        if let Change::Established(_) = change {
            let this = self.get_mut();
            assert!(!this.ready);
            this.ready = true;
            if ID == 0
                && let Err(error) = retain(conn)
            {
                this.unexpected.get_or_insert(error);
            }
        }
        Disposition::Accept
    }

    fn datagram<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
        _: Vec<u8>,
        _: clock::Moment<'d>,
    ) {
        self.get_mut()
            .unexpected
            .get_or_insert(Unexpected::Datagram);
    }

    fn stream<'scope, const READY: bool>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
        event: stream::BoundEvent<'scope>,
        _: clock::Moment<'d>,
    ) -> Disposition {
        let error = match event.event() {
            Event::Writable => return Disposition::Accept,
            Event::Readable { id } => Unexpected::Stream(id),
            Event::Reset { .. } | Event::Stopped { .. } => Unexpected::StreamEvent,
        };
        self.get_mut().unexpected.get_or_insert(error);
        Disposition::Accept
    }

    fn close(self: Pin<&mut Self>, _: handler::Close, _: (), _: id::Handle<id::Driver<'d>, ID>) {
        let this = self.get_mut();
        assert!(!this.closed);
        this.closed = true;
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut()
            .unexpected
            .get_or_insert(Unexpected::Receive(error));
    }

    fn observer(
        self: Pin<&mut Self>,
        interest: Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, ID>>> {
        matches!(
            interest,
            Interest::Queued | Interest::Flight | Interest::Socket | Interest::Transmit
        )
        .then_some(self)
    }
}

impl<'d, const ID: u8> Observe<SocketEvent<'_, id::Driver<'d>, ID>>
    for Pin<&mut &mut Observed<'d, ID>>
{
    fn observe(self, event: SocketEvent<'_, id::Driver<'d>, ID>) {
        let this = self.get_mut();
        this.pending.observe(&event);
        if let SocketEvent::Settled(_, _, _, outcome, _, _) = event {
            assert!(matches!(outcome, Outcome::Sent(_)));
            this.sent = true;
        }
    }
}

impl<'d, const ID: u8> release::Observer<id::Handle<id::Driver<'d>, ID>>
    for Pin<&mut &mut Observed<'d, ID>>
{
    type Mode = evidence::On;

    fn release(
        &mut self,
        _: id::Handle<id::Driver<'d>, ID>,
        [charge]: [hold::Charge; 1],
        source: admit::Source,
        cause: release::Cause,
    ) {
        let this = self.as_mut().get_mut();
        assert!(ID == 0 && !this.closed);
        assert!(this.released.replace((source, charge, cause)).is_none());
    }
}

impl<I, P, const ID: u8> events::Certificate<I, P> for Pin<&mut &mut Observed<'_, ID>> {
    fn certificate(&mut self, _: I, _: P, error: &rustls::Error) {
        self.as_mut()
            .get_mut()
            .unexpected
            .get_or_insert_with(|| Unexpected::Certificate(error.clone()));
    }

    fn packets(&mut self) -> Option<&mut (impl events::Packet<P> + '_)> {
        Some(self)
    }
}

impl<P, const ID: u8> events::Packet<P> for Pin<&mut &mut Observed<'_, ID>> {
    fn packet(&mut self, _: P, _: usize, error: &Diagnostic) {
        self.as_mut()
            .get_mut()
            .unexpected
            .get_or_insert_with(|| Unexpected::Diagnostic(error.clone()));
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'d, 'a> {
    #[pin]
    #[app]
    pub server: crate::Host<'d, 0, &'a mut Observed<'d, 0>>,
    #[pin]
    #[app(control)]
    pub client: crate::Host<'d, 1, &'a mut Observed<'d, 1>>,
}
