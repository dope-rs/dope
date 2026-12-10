use crate::{
    conn::{
        life::{initial, options},
        wire::path::local::routes,
    },
    errors,
    proto::datagram::Size,
    runtime::{
        mux::{
            auth,
            router::{State, routing::issuer::Source as _},
        },
        routing::PeerRoute,
    },
    stream,
    wire::packet::cid,
};
use o3::depot::queue::links;
use std::time;

pub(crate) struct Opening<'a, 'd, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    pub(crate) root: &'a mut State<'d, A, C, DOMAIN, B>,
    pub(crate) front: routes::raw::Front,
    pub(crate) limit: Size,
    pub(crate) now: time::Instant,
    local: (cid::Id, u64),
}

impl<'a, 'd, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv>
    Opening<'a, 'd, A, C, DOMAIN, B>
{
    pub(super) fn new(
        root: &'a mut State<'d, A, C, DOMAIN, B>,
        front: routes::raw::Front,
        limit: Size,
        local: (cid::Id, u64),
        now: time::Instant,
    ) -> Self {
        Self {
            root,
            front,
            limit,
            local,
            now,
        }
    }

    pub(super) fn preflight(
        root: &'a mut State<'d, A, C, DOMAIN, B>,
        options: &options::Options,
        now: time::Instant,
    ) -> Result<Self, errors::Preflight> {
        if root.lifecycle.shutting_down {
            return Err(errors::Preflight::Closed);
        }
        let front = root
            .table
            .registry
            .entries
            .front()
            .ok_or(errors::Preflight::Capacity)?;
        let limit = root
            .binding
            .packet_cap(options, root.outgoing.bytes_capacity)
            .ok_or(errors::Preflight::InvalidConfig)?;
        let local = root
            .binding
            .next_cid(&root.table.registry, None)
            .ok_or(errors::Preflight::IdentifierSpaceExhausted)?;
        Ok(Self::new(root, front, limit, local, now))
    }

    pub(super) fn request<'o>(
        &self,
        dcid: cid::Id,
        options: &'o mut options::Options,
    ) -> initial::Client<'o> {
        initial::Client::new(dcid, self.local.0, options)
    }

    pub(super) fn client<'o>(
        root: &'a mut State<'d, A, C, DOMAIN, B>,
        options: &'o mut options::Options,
        route: impl PeerRoute,
        now: time::Instant,
    ) -> Result<(Self, initial::Client<'o>), errors::Preflight> {
        let open = Self::preflight(root, options, now)?;
        let remote = open
            .root
            .binding
            .issuer
            .cid(route)
            .ok_or(errors::Preflight::IdentifierSpaceExhausted)?;
        let client = open.request(remote, options);
        Ok((open, client))
    }

    pub(crate) fn activate(self, index: links::Index, alias: Option<(cid::Id, u64)>) {
        self.root.table.publish_cids(index, self.local, alias);
        self.root
            .table
            .settle(&mut self.root.binding, index, self.now, None);
    }
}
