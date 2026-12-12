use crate::{
    conn::{
        self, id,
        life::{accept, options},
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
            Gate, Opening, Projection, State,
            routing::{issuer::Source as _, packets},
            sealed::reply::Reply,
        },
    },
    runtime::routing::{LocalRoute as _, Placed, Turn},
    security::{qkdf, relay::Ticket, secrets},
    stream,
    wire::packet::{long, version},
};
use dope_sys::io::socket::route::selector;
use o3::{
    base::cell::region,
    buffer::{self, bytes::scope::Owner},
};
use std::{net, pin, time};

struct Admitted<'scope, 'gate> {
    proof: Option<secrets::Proof>,
    seen: Option<epoch::Observed<'scope>>,
    front: routes::raw::Front,
    turn: Option<Turn<'gate>>,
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
    for<'p> &'p mut I: long::raw::Sequence,
    P: ingress::Policy<I, B>,
{
    let root = &mut *this.state;
    let server = this.server.as_ref();
    if root.lifecycle.shutting_down {
        return Ok(());
    }
    let outer = input.as_ref().len();
    let (from, input) = match root.binding.route.prefix() {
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
    let hash = root.table.registry.cids.state().hash(bytes);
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
    let Some(server) = server else {
        return Ok(());
    };
    let init = match long::Admission::try_new(input) {
        Ok(packet) => packet,
        Err(_) => return Ok(()),
    };
    if init.dcid().len() < 8 || root.lifecycle.admission_closed {
        return Ok(());
    }
    let mut handler = this.handler;
    let retry = this.retry;
    region::Seed::scope(&mut (), |seed, ()| {
        let cfg = A::config(server).0;
        if init.datagram_len() > pmtud::MAX_PMTU as usize {
            return Err(errors::Receive::Packet(conn::Error::PacketCeiling));
        }
        let alias = (init.dcid().into_owned(), hash);
        let dcid = alias.0;
        let gate = if init.is_single() {
            let Some(admitted) = admit(root, cfg, from, retry, &init, seed)? else {
                return Ok(());
            };
            Ok(admitted)
        } else {
            Err((retry, seed))
        };
        let keys = qkdf::Initial::try_new(dcid.as_ref())
            .and_then(qkdf::Pair::try_server)
            .map_err(|error| errors::Receive::Accept(errors::Connect::Protocol(error.into())))?;
        let (init, failure) = init.decrypt(&keys.peer).map_err(errors::Receive::Packet)?;
        let Admitted {
            proof,
            seen,
            front,
            turn,
        } = match gate {
            Ok(admitted) => admitted,
            Err((retry, seed)) => {
                let Some(admitted) = admit(root, cfg, from, retry, &init, seed)? else {
                    return Ok(());
                };
                admitted
            }
        };
        let remote = init.scid().into_owned();
        let limit = root
            .binding
            .packet_cap(cfg, root.outgoing.bytes_capacity)
            .ok_or(errors::Receive::Packet(conn::Error::PacketCeiling))?;
        let input = init.into_inner();
        let local = root
            .binding
            .next_cid(&root.table.registry, Some(dcid.as_slice()))
            .ok_or(errors::Receive::Packet(conn::Error::ConnectionIdLimit))?;
        let cid = local.0;
        let ids = match proof {
            Some(proof) => accept::Ids::validated(dcid, cid, remote, proof),
            None => accept::Ids::initial(dcid, cid, remote),
        };
        let token = match (&cfg.security.retry_token_secret, seen) {
            (Some(secret), Some(seen)) => Some(
                secrets::Address(&secret.0).issue(
                    &from,
                    seen.expire(secrets::ADDRESS_TOKEN_TTL)
                        .map_err(errors::Receive::Expiry)?,
                    root.binding
                        .issuer
                        .nonce()
                        .ok_or(errors::Receive::Packet(conn::Error::ConnectionIdLimit))?,
                ),
            ),
            _ => None,
        };
        let (conn, tls) = A::accept(server, ids.with_token(token), auth::ServerConfig(cfg, keys))
            .map_err(errors::Receive::Accept)?;
        let open = Opening::new(root, front, limit, local, now);
        let handle = routes::Table::install(open, handler.as_mut(), conn, tls, from, Some(alias))
            .map_err(|error| match error {
            errors::Connect::ApplicationRejected => errors::Receive::ApplicationRejected,
            error => errors::Receive::Accept(error),
        })?;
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

fn admit<'scope, 'gate, 'd, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv>(
    root: &mut State<'d, A, C, DOMAIN, B>,
    cfg: &options::Options,
    from: Peer,
    gate: &'gate mut Gate,
    init: &long::Admission<impl buffer::raw::Source>,
    seed: region::Seed<'scope>,
) -> Result<Option<Admitted<'scope, 'gate>>, errors::Receive> {
    let scope = seed.token().proof();
    let dcid = init.dcid();
    let token = init.token();
    let address = cfg.security.retry_token_secret.as_ref();
    let front = root.table.registry.entries.front();
    let (proof, seen, turn) = 'gate: {
        let (key, secret, issued, offer) = match gate {
            Gate::Spread(key, spread, site) => {
                let seen = epoch::WALL_CLOCK
                    .observe(scope)
                    .map_err(errors::Receive::Civil)?;
                let Ok(proof) = spread.secret().present(address, &from, token, dcid, &seen) else {
                    return Ok(None);
                };
                let (secret, placed) = spread
                    .place(*site, &from, dcid, &seen, proof, front.is_some())
                    .map_err(errors::Receive::Expiry)?;
                match placed {
                    Placed::Home(proof, turn) => break 'gate (Some(proof), Some(seen), turn),
                    Placed::Repeat(scid, expiry) => (&*key, secret, (scid, expiry), None),
                    Placed::Away(shard, expiry, offer) => {
                        let Some(scid) = root
                            .binding
                            .issuer
                            .cid(shard)
                            .filter(|cid| cid.as_ref_id() != dcid)
                        else {
                            return Ok(None);
                        };
                        (&*key, secret, (scid, expiry), offer)
                    }
                }
            }
            Gate::Token(_) | Gate::Open => {
                let Some(secret) = address else {
                    if secrets::Address::admit(token).is_err()
                        || cfg.security.require_address_validation
                    {
                        return Ok(None);
                    }
                    break 'gate (None, None, None);
                };
                let seen = epoch::WALL_CLOCK
                    .observe(scope)
                    .map_err(errors::Receive::Civil)?;
                let Ok(proof) = secret.present(address, &from, token, dcid, &seen) else {
                    return Ok(None);
                };
                let (Gate::Token(key), None) = (&*gate, &proof) else {
                    break 'gate (proof, Some(seen), None);
                };
                let expiry = seen
                    .expire(secrets::RETRY_TOKEN_TTL)
                    .map_err(errors::Receive::Expiry)?;
                let Some((scid, _)) = root
                    .binding
                    .next_cid(&root.table.registry, Some(dcid.into_slice()))
                else {
                    return Ok(None);
                };
                (key, secret, (scid, expiry), None)
            }
        };
        let queued = Reply::retry(&mut root.outgoing, from, cfg, init, key, secret, issued)?;
        if let (Some(offer), Some(queued)) = (offer, queued) {
            offer.queued(issued.0, issued.1, queued);
        }
        return Ok(None);
    };
    let Some(front) = front else {
        return Ok(None);
    };
    Ok(Some(Admitted {
        proof,
        seen,
        front,
        turn,
    }))
}
