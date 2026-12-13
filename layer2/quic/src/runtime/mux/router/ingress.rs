use crate::{
    conn::{
        self, id,
        life::options,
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
            Install, Opening, Place, Projection, Server, State,
            routing::packets,
            sealed::{reply::Reply, state::Gate},
        },
    },
    runtime::routing::{Encode as _, Pin, Placed, Turn},
    security::{crypto::error, qkdf, relay::Ticket, secrets},
    stream,
    wire::packet::{cid, long, version},
};
use dope_sys::io::socket::route::selector;
use o3::{
    base::cell::region,
    buffer::{self, bytes::scope::Owner},
    depot::queue::indexed::fifo,
};
use rustls::Side;
use std::{net, pin, time};

struct Received<P, S> {
    init: long::Admission<P>,
    from: Peer,
    outer: usize,
    hash: u64,
    state: S,
}

type Opened<P, S> = (
    Received<long::Datagram<P>, S>,
    qkdf::Pair,
    Option<error::Error>,
);

impl<P: long::Buffer, S> Received<P, S> {
    fn decrypt(self) -> Result<Opened<P, S>, errors::Receive> {
        let keys = qkdf::Pair::try_new(self.init.dcid().into_slice(), Side::Server)
            .map_err(|error| errors::Receive::Accept(errors::Connect::Protocol(error.into())))?;
        let (init, failure) = self
            .init
            .decrypt(&keys.peer)
            .map_err(errors::Receive::Packet)?;
        Ok((
            Received {
                init,
                from: self.from,
                outer: self.outer,
                hash: self.hash,
                state: self.state,
            },
            keys,
            failure,
        ))
    }
}

struct Admitted<'gate> {
    proof: Option<secrets::Proof>,
    front: fifo::Front,
    turn: Option<Turn<'gate>>,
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
    let header = packets::Header::new(input.as_ref());
    let Some(bytes) = header.dcid::<A::LocalRoute>() else {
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
    let short = header.is_short().then_some(bytes);
    if Reply::reset(root, server, from, input.as_ref(), short, now)? || !header.is_opening() {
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
    let front = root.table.registry.entries.front();
    let Some(retry) = Place::<A::LocalRoute>::gate(retry, front.is_some()) else {
        return Ok(());
    };
    let mut handler = this.handler;
    region::Seed::scope(&mut (), |seed, ()| {
        let cfg = A::config(server).0;
        let received = Received {
            init,
            from,
            outer,
            hash,
            state: (),
        };
        let Some(admitted) = admit(root, cfg, retry, received, front, seed)? else {
            return Ok(());
        };
        let (received, keys, failure) = admitted.decrypt()?;
        let Received {
            init,
            from,
            outer,
            hash,
            state: Admitted { proof, front, turn },
        } = received;
        let limit = root
            .binding
            .packet_cap(cfg, root.outgoing.bytes_capacity)
            .ok_or(errors::Receive::Packet(conn::Error::PacketCeiling))?;
        let dcid = init.dcid();
        let local = root
            .binding
            .next_cid(&root.table.registry, Some(dcid.into_slice()))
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

fn admit<'scope, 'gate, 'd, A, C, const DOMAIN: u8, B, P>(
    root: &mut State<'d, A, C, DOMAIN, B>,
    cfg: &options::Options,
    gate: Gate<'gate>,
    received: Received<P, ()>,
    front: Option<fifo::Front>,
    seed: region::Seed<'scope>,
) -> Result<Option<Received<P, Admitted<'gate>>>, errors::Receive>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
    P: buffer::raw::Source,
{
    let init = &received.init;
    let from = received.from;
    let scope = seed.token().proof();
    let dcid = init.dcid();
    let token = init.token();
    let (proof, turn) = 'gate: {
        let address = cfg
            .security
            .validation
            .as_ref()
            .map(|policy| &policy.secret);
        let route = (dcid, root.binding.route.retry_scope());
        let (key, secret, scid, offer, seen) = match (gate, address) {
            (Gate::Direct(_), None) => {
                if secrets::Address::admit(token).is_err() {
                    return Ok(None);
                }
                break 'gate (None, None);
            }
            (Gate::Spread(owner), address) => {
                let key = &owner.key;
                let spread = &mut owner.dispatch;
                let seen = epoch::WALL_CLOCK
                    .observe(scope)
                    .map_err(errors::Receive::Civil)?;
                let Ok(proof) = spread.secret().present(address, &from, token, route, &seen) else {
                    return Ok(None);
                };
                let valid = match proof {
                    Some(proof @ secrets::Proof::Retry(_)) => break 'gate (Some(proof), None),
                    Some(secrets::Proof::Address(valid)) => front.is_some().then_some(valid),
                    None => None,
                };
                let (secret, pin) = spread.pin(dcid);
                match (pin, valid) {
                    (Pin::Home, Some(valid)) => {
                        break 'gate (Some(secrets::Proof::Address(valid)), None);
                    }
                    (Pin::Home, None) => (key, secret, init.scid(), None, seen),
                    (Pin::Open(wheel), valid) => {
                        let scid = init.scid();
                        let placed = wheel.place(
                            secret,
                            &from,
                            (dcid, scid),
                            &seen,
                            valid,
                            &mut root.outgoing,
                        );
                        match placed {
                            Placed::Home(valid, turn) => {
                                break 'gate (Some(secrets::Proof::Address(valid)), Some(turn));
                            }
                            Placed::Repeat(outcome) => {
                                outcome.map_err(Reply::failure)?;
                                return Ok(None);
                            }
                            Placed::Retry(offer) => (key, secret, scid, Some(offer), seen),
                        }
                    }
                }
            }
            (Gate::Direct(key), Some(secret)) => {
                let seen = epoch::WALL_CLOCK
                    .observe(scope)
                    .map_err(errors::Receive::Civil)?;
                let Ok(proof) = secret.present(Some(secret), &from, token, route, &seen) else {
                    return Ok(None);
                };
                let (Some(key), None) = (key, &proof) else {
                    break 'gate (proof, None);
                };
                (key, secret, init.scid(), None, seen)
            }
        };
        Reply::retry(root, from, (dcid, scid), key, secret, offer, seen)?;
        return Ok(None);
    };
    let Some(front) = front else {
        return Ok(None);
    };
    if matches!(proof, Some(secrets::Proof::Retry(_))) && !root.binding.route.is_home(dcid) {
        return Ok(None);
    }
    Ok(Some(Received {
        init: received.init,
        from: received.from,
        outer: received.outer,
        hash: received.hash,
        state: Admitted { proof, front, turn },
    }))
}
