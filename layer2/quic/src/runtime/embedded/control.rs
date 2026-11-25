use std::{net, num::NonZero};

use dope::core::driver::schedule::clock;
use dope::manifold::app::dispatch;
use o3::buffer::{Residency as _, resident};
use dope::manifold::network::datagram::packet::Packet;

use crate::conn::id;
use crate::conn::life::{options, tls::clients};
use crate::errors;
use crate::runtime::embedded;
use crate::runtime::embedded::link;
use crate::runtime::mux::app;
use crate::runtime::mux::handler;
use crate::runtime::mux::output;
use crate::runtime::routing;
use crate::stream;
use handler::hook::set;
use handler::hook::wire::cert;
use handler::hook::wire::packet;
use output::quantum::Quantum;

/// Exclusive coordination access to one installed socket-free endpoint.
#[repr(transparent)]
pub struct Control<'step, 'd, const ID: u8, H, B, S>
where
    H: handler::Handler<ID, B, resident::Shared<'d>, id::Driver<'d>>,
    B: stream::Recv,
{
    endpoint: dispatch::raw::Installed<'step, 'd, embedded::Endpoint<'d, ID, H, B, S>>,
}

impl<'step, 'd, const ID: u8, H, S, const ADAPTIVE: bool>
    Control<'step, 'd, ID, H, stream::RecvBuffer<'d, ADAPTIVE>, S>
where
    H: handler::Handler<ID, stream::RecvBuffer<'d, ADAPTIVE>, resident::Shared<'d>, id::Driver<'d>>,
{
    /// Relays one bounded output turn without copying packet bytes.
    /// A direction-branded link vacancy is reserved before the source queue
    /// releases its owner, so saturation leaves that queue untouched.
    pub fn relay<const ROUTE: u8, const TO: u8, DH, DS, const DESTINATION_ADAPTIVE: bool>(
        &mut self,
        dst: &mut Control<'_, 'd, TO, DH, stream::RecvBuffer<'d, DESTINATION_ADAPTIVE>, DS>,
        link: &mut link::Control<'_, 'd, ROUTE, ID, TO>,
        now: clock::Moment<'d>,
    ) -> Result<usize, embedded::Error<'d, ID, TO>>
    where
        DH: handler::Handler<
                TO,
                stream::RecvBuffer<'d, DESTINATION_ADAPTIVE>,
                resident::Shared<'d>,
                id::Driver<'d>,
            > + cert::Sink<TO, id::Driver<'d>>,
        DH::Events: set::Dispatch<
                DH,
                TO,
                stream::RecvBuffer<'d, DESTINATION_ADAPTIVE>,
                resident::Shared<'d>,
                id::Driver<'d>,
                Packet = packet::Off,
            >,
    {
        let mut source = self.endpoint.as_mut().project();
        source.flush.open();
        if let Some(flight) = link.reclaim() {
            source.mux.as_mut().output().recycle(flight);
        }
        source
            .mux
            .as_mut()
            .output()
            .drive_at(now)
            .map_err(embedded::Error::Source)?;
        let mut quota = Quantum::new();
        loop {
            if source.mux.as_mut().output().is_empty() {
                break;
            }
            let Some(slot) = link.vacancy() else {
                source.flush.block();
                break;
            };
            let Some(credit) = quota.credit() else {
                break;
            };
            let mut output = source.mux.as_mut().output();
            let ((flight, restore, packets, bytes), grant) = match output.take_front(credit) {
                output::Submit::Accepted(item, grant) => (item, grant),
                output::Submit::Empty | output::Submit::Deferred => break,
                output::Submit::Rejected(never) => match never {},
            };
            let count = flight.packet_count();
            let len = flight.byte_len();
            let remaining_packets = *packets - count.get();
            let remaining_bytes = *bytes - len;
            let link::Vacancy {
                vacant,
                local,
                peer,
                max_flight_resident_bytes,
                retainer,
                direction: _,
            } = slot;
            let actual = flight.addr();
            if actual != *peer {
                drop(vacant);
                restore.push_front(flight);
                return Err(embedded::Error::WrongPeer {
                    actual,
                    expected: *peer,
                });
            }
            let resident = flight.resident();
            if resident > max_flight_resident_bytes {
                drop(vacant);
                restore.push_front(flight);
                return Err(embedded::Error::FlightTooLarge {
                    resident_bytes: resident,
                    limit: max_flight_resident_bytes,
                });
            }
            let segment = flight
                .segment_size()
                .map_or(NonZero::<usize>::MAX, NonZero::<usize>::from);
            let resident = resident as u32;
            let mut transfer = match vacant.try_adopt(flight, resident) {
                Ok(transfer) => transfer,
                Err(rejected) => {
                    let (flight, error) = rejected.into_parts();
                    restore.push_front(flight);
                    return Err(embedded::Error::Projection {
                        projected: error.projected(),
                        resident: error.resident(),
                    });
                }
            };
            let received = 'receive: {
                let mut target = dst.endpoint.as_mut().project();
                for prefix in transfer.chunks_mut(segment) {
                    if let Err(error) = target.mux.as_mut().observe(now, |mut turn| {
                        turn.receive(*local, Packet::from_prefix(prefix), retainer)
                    }) {
                        break 'receive Err(error);
                    }
                }
                Ok(())
            };
            drop(transfer);
            *packets = remaining_packets;
            *bytes = remaining_bytes;
            drop(restore);
            drop(output);
            if let Some(flight) = link.reclaim() {
                source.mux.as_mut().output().recycle(flight);
            }
            received.map_err(embedded::Error::Receive)?;
            if grant.commit().is_exhausted() {
                break;
            }
        }
        dst.endpoint
            .as_mut()
            .project()
            .mux
            .as_mut()
            .output()
            .drive_at(now)
            .map_err(embedded::Error::Destination)?;
        Ok(quota.packets())
    }
}

impl<'step, 'd, const ID: u8, H, B, S> Control<'step, 'd, ID, H, B, S>
where
    H: handler::Handler<ID, B, resident::Shared<'d>, id::Driver<'d>>,
    B: stream::Recv,
{
    pub(super) fn new(
        inner: dispatch::raw::Installed<'step, 'd, embedded::Endpoint<'d, ID, H, B, S>>,
    ) -> Self {
        Self { endpoint: inner }
    }

    pub fn handler(&self) -> &H {
        self.endpoint.as_ref().get_ref().handler()
    }

    pub fn len(&self) -> usize {
        self.endpoint.as_ref().get_ref().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn sole(&self) -> Option<id::Handle<id::Driver<'d>, ID>> {
        self.endpoint.as_ref().get_ref().sole()
    }

    pub fn seal(&mut self) {
        self.endpoint.as_mut().project().mux.seal();
    }

    pub fn connect<R: routing::PeerRoute>(
        &mut self,
        now: clock::Moment<'d>,
        peer: net::SocketAddr,
        auth: &clients::Authority,
        opts: options::Options,
        route: R,
    ) -> Result<id::Handle<id::Driver<'d>, ID>, errors::Connect> {
        self.endpoint
            .as_mut()
            .project()
            .mux
            .observe(now, |mut turn| {
                turn.protocol().connect_with(peer, auth, opts, route)
            })
    }

    pub fn try_close(
        &mut self,
        now: clock::Moment<'d>,
        handle: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<(), errors::Access> {
        self.endpoint
            .as_mut()
            .project()
            .mux
            .observe(now, |mut turn| turn.protocol().try_close(handle))
    }

    pub fn with<R>(
        &mut self,
        now: clock::Moment<'d>,
        handle: id::Handle<id::Driver<'d>, ID>,
        op: impl for<'scope> FnOnce(
            app::Connection<'scope, H::Connection, ID, B, resident::Shared<'d>, id::Driver<'d>>,
        ) -> R,
    ) -> Result<R, errors::Access> {
        self.endpoint
            .as_mut()
            .project()
            .mux
            .observe(now, |mut turn| turn.with_app(handle, op))
    }
}
