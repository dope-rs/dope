use crate::{
    conn::{
        id,
        life::{self, initial, options, tls::clients},
    },
    errors,
    proto::datagram::Size,
    runtime::{
        mux::{self, auth, handler, router::State},
        routing::PeerRoute,
    },
    stream,
    wire::packet::cid,
};
use o3::{base::cell::region::Identity, depot::queue::links};
use std::{net, pin, time};

pub(super) struct Opening<'a, 'd, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    pub(super) root: &'a mut State<'d, A, C, DOMAIN, B>,
    index: links::Index,
    limit: Size,
    local: (cid::Id, u64),
}

impl<'a, 'd, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv>
    Opening<'a, 'd, A, C, DOMAIN, B>
{
    pub(super) fn client(
        root: &'a mut State<'d, A, C, DOMAIN, B>,
        options: &options::Options,
    ) -> Result<Self, errors::Preflight> {
        if root.lifecycle.shutting_down {
            return Err(errors::Preflight::Closed);
        }
        let index = root.table.registry.entries.state()[mux::FREE_QUEUE]
            .first()
            .ok_or(errors::Preflight::Capacity)?;
        let limit = root
            .binding
            .packet_cap(options, root.outgoing.bytes_capacity)
            .ok_or(errors::Preflight::InvalidConfig)?;
        let local = root
            .binding
            .next_cid(&root.table.registry, None)
            .ok_or(errors::Preflight::IdentifierSpaceExhausted)?;
        Ok(Self {
            root,
            index,
            limit,
            local,
        })
    }

    pub(super) fn start<H, R: PeerRoute>(
        self,
        handler: pin::Pin<&mut H>,
        scope: Identity<'_>,
        peer: net::SocketAddr,
        options: &mut options::Options,
        dcid: cid::Id,
        route: R,
        auth: clients::Authority,
        token: Option<life::Token>,
        tls: Option<A::Session>,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
    {
        let conn = initial::Client::new(dcid, self.local.0, options)
            .try_direct::<DOMAIN, B, 1>(auth, route, token)?;
        let handle = self.root.table.registry.install(
            &self.root.binding,
            self.index,
            handler,
            scope,
            conn,
            tls,
            peer.into(),
            self.limit,
            now,
        )?;
        self.root.activate(self.index, self.local, None, now);
        Ok(handle)
    }
}
