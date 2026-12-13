use dope::core::driver::route::Identity;
use dope::core::driver::schedule::ready;
use dope::manifold::client::{close, conn};

use crate::{
    lookup::error,
    net::stream::cursor::Cursor,
    storage::queries::{StreamStatus, index},
};

#[derive(Clone, Copy)]
pub(super) struct Bind<'d, ID: Identity> {
    pub(super) token: conn::Id<'d, ID>,
    pub(super) server: crate::ServerIndex,
    pub(super) wake: ready::Target<'d>,
    pub(super) ids: Cursor,
    pub(super) blocked: bool,
}

#[derive(Clone, Copy)]
pub(super) struct Retiring<'d, ID: Identity, const LANES: usize> {
    pub(super) token: conn::Id<'d, ID>,
    pub(super) server: crate::ServerIndex,
    pub(super) branches: index::Retirement<LANES>,
    pub(super) error: Option<error::Kind>,
}

#[derive(Clone, Copy)]
pub(super) enum Link<'d, ID: Identity, const LANES: usize> {
    Open(Bind<'d, ID>),
    Retiring(Retiring<'d, ID, LANES>),
}

impl<ID: Identity> Bind<'_, ID> {
    pub(super) fn close(self, status: StreamStatus) -> Option<close::Reason> {
        if status.live && !status.live_for_server {
            return Some(close::Reason::EndpointRetired);
        }
        if self.ids.next().is_none() && status.pending_for_server && !status.transactions {
            return Some(close::Reason::Local(close::LocalOrigin::ScheduledRotation));
        }
        None
    }
}

impl<'d, ID: Identity, const LANES: usize> Link<'d, ID, LANES> {
    pub(super) const fn token(self) -> conn::Id<'d, ID> {
        match self {
            Self::Open(bind) => bind.token,
            Self::Retiring(retiring) => retiring.token,
        }
    }
}
