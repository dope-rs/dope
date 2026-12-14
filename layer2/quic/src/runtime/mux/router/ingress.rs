use crate::{
    conn::{
        self, id,
        wire::{
            ingress::{self, events},
            path::local::routes,
        },
    },
    errors,
    proto::{epoch, path::Peer, recovery::pmtud},
    runtime::mux::{
        auth, handler,
        router::{
            Install, Opening, Place, Projection, Server,
            sealed::{reply::Reply, state::Gate},
        },
    },
    runtime::routing::{Encode as _, LocalRoute, Pin, Placed},
    security::{qkdf, relay::Ticket, secrets},
    stream,
    wire::packet::{self, cid, long, version},
};
use dope_sys::io::socket::route::selector;
use o3::{
    base::cell::region,
    buffer::{self, bytes::scope::Owner},
};
use rustls::Side;
use std::{net, pin, time};

fn header<L: LocalRoute>(wire: &[u8]) -> Option<(u8, &[u8])> {
    let first = *wire.first()?;
    let bytes = if first & packet::FORM_LONG != 0 {
        let len = usize::from(*wire.get(5)?);
        wire.get(6..6usize.checked_add(len)?)?
    } else {
        wire.get(1..=L::Bound::LEN)?
    };
    Some((first, bytes))
}

type Admission = (Peer, (cid::Id, u64), cid::Id, Option<secrets::Proof>);

pub(crate) struct Ingress(Admission);

impl Ingress {
    pub(crate) fn into_parts(self) -> Admission {
        self.0
    }
}

pub(in crate::runtime) fn receive<'d, A, H, const DOMAIN: u8, B, I, P>(
    mut this: Projection<'_, 'd, H, DOMAIN, B, A>,
    from: net::SocketAddr,
    input: I,
    keep: P,
    now: time::Instant,
) -> Result<(), errors::Receive>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    for<'h, 'peer> pin::Pin<&'h mut H>:
        events::Sink<id::Handle<A::Identity, DOMAIN>, &'peer net::SocketAddr>,
    I: long::Buffer + buffer::raw::Store,
    for<'p> &'p mut I: long::Sequence,
    P: ingress::Policy<I, B>,
{
    let root = &mut *this.state;
    let server = this.server.as_ref().map(|server| &server.authority);
    if root.lifecycle.shutting_down {
        return Ok(());
    }
    let outer = input.as_ref().len();
    let (from, input) = match root.binding.route.framing() {
        None => (Peer::from(from), input),
        Some(plan) => region::Seed::scope(&mut (), |seed, ()| {
            let owner = Owner::new(input, seed);
            match plan
                .try_parse(owner.view())
                .map_err(errors::Receive::Framing)?
            {
                selector::Frame::Direct => Ok((Peer::from(from), owner.into_inner())),
                selector::Frame::Prefixed {
                    prefix,
                    remaining: rest,
                } => {
                    let ticket = Ticket::try_from(prefix).map_err(errors::Receive::Relay)?;
                    Ok((Peer::relayed(from, ticket), owner.project(rest)))
                }
            }
        })?,
    };
    if server.is_some()
        && let Some(request) = version::Unsupported::decode(input.as_ref())
    {
        if Reply::reset(root, server, from, input.as_ref(), None, now)? {
            return Ok(());
        }
        if long::is_initial_size(input.as_ref().len()) {
            Reply::version(&mut root.outgoing, from, request)?;
        }
        return Ok(());
    }
    let Some((first, bytes)) = header::<A::LocalRoute>(input.as_ref()) else {
        Reply::reset(root, server, from, input.as_ref(), None, now)?;
        return Ok(());
    };
    let hash = root.table.registry.cids.hash(bytes);
    if let Some((handle, local)) = root.resolve(bytes, hash) {
        let observer = events::Datagram::new(
            &mut this.handler,
            handle,
            from.socket_addr(),
            input.as_ref().len(),
        );
        return routes::Table::receive(
            root,
            now,
            observer,
            local,
            (from, outer),
            long::Datagram::protected(input),
            keep,
        );
    }
    let short =
        (first & (packet::FORM_LONG | packet::FIXED_BIT) == packet::FIXED_BIT).then_some(bytes);
    if Reply::reset(root, server, from, input.as_ref(), short, now)?
        || !packet::OPENING.contains(&first)
    {
        return Ok(());
    }
    let Some(Server {
        authority: server,
        gate: retry,
    }) = this.server
    else {
        return Ok(());
    };
    if bytes.len() < secrets::Retry::MIN_ODCID || root.lifecycle.admission_closed {
        return Ok(());
    }
    if input.as_ref().len() > pmtud::MAX_PMTU as usize {
        return Err(errors::Receive::Packet(conn::Error::PacketCeiling));
    }
    let init = match long::Admission::try_new(input) {
        Ok(packet) => packet,
        Err(_) => return Ok(()),
    };
    let front = root.table.entries.front();
    let Some(retry) = Place::<A::LocalRoute>::gate(retry, front.is_some()) else {
        return Ok(());
    };
    let mut handler = this.handler;
    region::Seed::scope(&mut (), |seed, ()| {
        let cfg = A::config(server).0;
        let dcid = init.dcid();
        let (proof, turn) = 'gate: {
            let token = init.token();
            let address = cfg
                .security
                .validation
                .as_ref()
                .map(|policy| &policy.secret);
            let secret = match (&retry, address) {
                (Gate::Direct(_), None) => {
                    if secrets::Address::admit(token).is_err() {
                        return Ok(());
                    }
                    break 'gate (None, None);
                }
                (Gate::Direct(_), Some(secret)) => secret,
                (Gate::Spread(owner), _) => owner.secret(),
            };
            let seen = epoch::WALL_CLOCK
                .observe(seed.token().proof())
                .map_err(errors::Receive::Civil)?;
            let route = (dcid, root.binding.route.retry_scope());
            let Ok(proof) = secret.present(address, &from, token, route, &seen) else {
                return Ok(());
            };
            let (key, secret, scid, offer) = match retry {
                Gate::Direct(key) => {
                    let (Some(key), None) = (key, &proof) else {
                        break 'gate (proof, None);
                    };
                    (key, secret, init.scid(), None)
                }
                Gate::Spread(owner) => {
                    let valid = match proof {
                        Some(proof @ secrets::Proof::Retry(_)) => break 'gate (Some(proof), None),
                        Some(secrets::Proof::Address(valid)) => front.is_some().then_some(valid),
                        None => None,
                    };
                    let (key, secret, pin) = owner.pin(dcid);
                    match (pin, valid) {
                        (Pin::Home, Some(valid)) => {
                            break 'gate (Some(secrets::Proof::Address(valid)), None);
                        }
                        (Pin::Home, None) => (key, secret, init.scid(), None),
                        (Pin::Open(wheel), valid) => {
                            let scid = init.scid();
                            match wheel.place(
                                secret,
                                &from,
                                (dcid, scid),
                                &seen,
                                valid,
                                &mut root.outgoing,
                            ) {
                                Placed::Home(valid, turn) => {
                                    break 'gate (Some(secrets::Proof::Address(valid)), Some(turn));
                                }
                                Placed::Repeat(outcome) => return outcome.map_err(Reply::failure),
                                Placed::Retry(offer) => (key, secret, scid, Some(offer)),
                            }
                        }
                    }
                }
            };
            return Reply::retry(root, from, (dcid, scid), key, secret, offer, seen);
        };
        let Some(front) = front else {
            return Ok(());
        };
        if matches!(proof, Some(secrets::Proof::Retry(_))) && !root.binding.route.is_home(dcid) {
            return Ok(());
        }
        let keys = qkdf::Pair::try_new(dcid.into_slice(), Side::Server)
            .map_err(|error| errors::Receive::Accept(errors::Connect::Protocol(error.into())))?;
        let (init, failure) = init.decrypt(&keys.peer).map_err(errors::Receive::Packet)?;
        let limit = root
            .binding
            .packet_cap(cfg, root.outgoing.bytes_capacity)
            .ok_or(errors::Receive::Packet(conn::Error::PacketCeiling))?;
        let dcid = init.dcid();
        let local = root
            .binding
            .next_cid(&root.table, Some(dcid.into_slice()))
            .ok_or(errors::Receive::Packet(conn::Error::ConnectionIdLimit))?;
        let arrival = Ingress((
            from,
            (dcid.into_owned(), hash),
            init.scid().into_owned(),
            proof,
        ));
        let input = init.into_inner();
        let open = Opening::new(root, front, limit, local, now);
        let handle = routes::Table::accept(
            open,
            handler.as_mut(),
            server,
            arrival,
            auth::ServerConfig(cfg, keys),
        )?;
        if let Some(turn) = turn {
            turn.spend();
        }
        let observer = events::Datagram::new(
            &mut handler,
            handle,
            from.socket_addr(),
            input.as_ref().len(),
        );
        routes::Table::receive(root, now, observer, None, (from, outer), input, keep)?;
        match failure {
            Some(error) => Err(errors::Receive::Packet(error.into())),
            None => Ok(()),
        }
    })
}
