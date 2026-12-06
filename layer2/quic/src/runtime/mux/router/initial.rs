use crate::{
    conn::{
        self, id,
        life::{accept, options},
        wire::ingress::{self, events},
    },
    errors,
    proto::{epoch, path::Peer, recovery::pmtud},
    runtime::mux::{
        self, auth, handler,
        router::{Opening, Router, State, reply::Reply},
    },
    security::{qkdf, secrets},
    stream,
    wire::packet::{
        cid,
        long::{self, retry},
    },
};
use o3::{base::cell::region::Identity, buffer};
use std::{net, pin, time};

enum AddressProof {
    Unvalidated,
    Retry { odcid: cid::Id },
    NewToken,
}

impl<'d, A, H, const DOMAIN: u8, B> Router<'d, H, DOMAIN, B, A>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
{
    pub(super) fn accept_initial<I, P>(
        self: pin::Pin<&mut Self>,
        from: Peer,
        outer: usize,
        input: I,
        hash: u64,
        keep: P,
        now: time::Instant,
    ) -> Result<(), errors::Receive>
    where
        for<'h, 'peer> pin::Pin<&'h mut H>:
            events::Sink<id::Handle<A::Identity, DOMAIN>, &'peer net::SocketAddr>,
        I: long::Buffer + buffer::raw::Store,
        for<'p> &'p mut I: long::raw::Sequence,
        P: ingress::Policy<I, B>,
        for<'p> P: ingress::Policy<<&'p mut I as long::raw::Sequence>::First, B>,
    {
        let this = self.project();
        let Some(server) = this.server.as_ref() else {
            return Ok(());
        };
        let init = match long::Admission::try_new(input) {
            Ok(packet) => packet,
            Err(_) => return Ok(()),
        };
        let root = this.state;
        if init.dcid().len() < 8 || root.lifecycle.admission_closed {
            return Ok(());
        }
        let mut handler = this.handler;
        let retry = this.retry.as_ref();
        Identity::scope(|scope| {
            let Some(index) = root.table.registry.entries.state()[mux::FREE_QUEUE].first() else {
                return Ok(());
            };
            let cfg = A::config(server).0;
            if init.datagram_len() > pmtud::MAX_PMTU as usize {
                return Err(errors::Receive::Packet(conn::Error::PacketCeiling));
            }
            let alias = (init.dcid().into_owned(), hash);
            let dcid = alias.0;
            let gate = if init.is_single() {
                let Some(admitted) = admit(root, scope.reborrow(), cfg, from, retry, &init)? else {
                    return Ok(());
                };
                Some(admitted)
            } else {
                None
            };
            let keys = qkdf::Initial::try_new(dcid.as_ref())
                .and_then(qkdf::Pair::try_server)
                .map_err(|error| {
                    errors::Receive::Accept(errors::Connect::Protocol(error.into()))
                })?;
            let (init, failure) = init.decrypt(&keys.peer).map_err(errors::Receive::Packet)?;
            let (proof, seen) = match gate {
                Some(admitted) => admitted,
                None => {
                    let Some(admitted) = admit(root, scope.reborrow(), cfg, from, retry, &init)?
                    else {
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
                AddressProof::Retry { odcid } => accept::Ids::retry(dcid, cid, remote, odcid, dcid),
                AddressProof::NewToken => accept::Ids::validated(dcid, cid, remote),
                AddressProof::Unvalidated => accept::Ids::initial(dcid, cid, remote),
            };
            let token = match (&cfg.security.retry_token_secret, seen) {
                (Some(secret), Some(seen)) => Some(
                    secrets::Address(&secret.0).issue(
                        &from,
                        seen.expire(secrets::ADDRESS_TOKEN_TTL)
                            .map_err(errors::Receive::Expiry)?,
                    ),
                ),
                _ => None,
            };
            let (conn, tls) =
                A::accept(server, ids.with_token(token), auth::ServerConfig(cfg, keys))
                    .map_err(errors::Receive::Accept)?;
            let handle = Opening::new(root, index, limit, local, now)
                .install(
                    handler.as_mut(),
                    scope.reborrow(),
                    conn,
                    tls,
                    from,
                    Some(alias),
                )
                .map_err(|error| match error {
                    errors::Connect::ApplicationRejected => errors::Receive::ApplicationRejected,
                    error => errors::Receive::Accept(error),
                })?;
            let observer = events::Datagram::new(
                &mut handler,
                handle,
                from.socket_addr(),
                input.as_ref().len(),
            );
            super::Set::new(root, now).receive_routed(observer, None, from, outer, input, keep)?;
            match failure {
                Some(error) => Err(errors::Receive::Packet(error.into())),
                None => Ok(()),
            }
        })
    }
}

fn admit<'scope, 'd, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv>(
    root: &mut State<'d, A, C, DOMAIN, B>,
    scope: Identity<'scope>,
    cfg: &options::Options,
    from: Peer,
    retry: Option<&retry::Key>,
    init: &long::Admission<impl buffer::raw::Source>,
) -> Result<Option<(AddressProof, Option<epoch::Observed<'scope>>)>, errors::Receive> {
    let dcid = init.dcid();
    let token = init.token();
    let admitted = 'gate: {
        let Some(secret) = cfg.security.retry_token_secret.as_ref() else {
            if !token.is_empty() && token.len() != secrets::Address::WIRE_LEN {
                return Ok(None);
            }
            if !cfg.security.require_address_validation {
                break 'gate (AddressProof::Unvalidated, None);
            }
            return Ok(None);
        };
        let seen = epoch::WALL_CLOCK
            .observe(scope)
            .map_err(errors::Receive::Civil)?;
        if let Some(odcid) = secret.validate(&from, token, dcid, &seen) {
            break 'gate (AddressProof::Retry { odcid }, Some(seen));
        }
        if secrets::Address(&secret.0).is_valid(&from, token, &seen) {
            break 'gate (AddressProof::NewToken, Some(seen));
        }
        if !token.is_empty() && token.len() != secrets::Address::WIRE_LEN {
            return Ok(None);
        }
        let Some(key) = retry else {
            break 'gate (AddressProof::Unvalidated, Some(seen));
        };
        let expiry = seen
            .expire(secrets::RETRY_TOKEN_TTL)
            .map_err(errors::Receive::Expiry)?;
        Reply::retry(root, from, cfg, init, key, secret, expiry)?;
        return Ok(None);
    };
    Ok(Some(admitted))
}
