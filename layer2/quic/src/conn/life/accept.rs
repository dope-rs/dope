use std::{cell::RefCell, sync::Arc};

use crate::conn::life::initial;
use crate::{conn, stream};
use o3::base::marker::ThreadBound;
use o3::depot::capacity;
use rustls::{
    ServerConfig,
    server::{NoServerSessionStorage, ServerSessionMemoryCache},
};

use crate::{
    conn::life::options,
    errors,
    proto::{early, path::Peer},
    runtime::mux::router::ingress::Ingress,
    security::secrets,
    wire::packet::cid,
};

/// Connection IDs required to construct one server-side QUIC connection.
pub struct Ids {
    pub(super) initial_dcid: cid::Id,
    pub(super) local_cid: cid::Id,
    pub(super) peer_cid: cid::Id,
    pub(super) proof: Option<secrets::Proof>,
}

impl Ids {
    /// Creates IDs for a connection accepted directly from its first Initial.
    pub fn initial(dcid: cid::Id, local: cid::Id, peer: cid::Id) -> Self {
        Self {
            initial_dcid: dcid,
            local_cid: local,
            peer_cid: peer,
            proof: None,
        }
    }

    pub(crate) fn admitted(arrival: Ingress, local: cid::Id) -> (Self, Peer, u64) {
        let (from, alias, peer_cid, proof) = arrival.into_parts();
        let ids = Self {
            initial_dcid: alias.0,
            local_cid: local,
            peer_cid,
            proof,
        };
        (ids, from, alias.1)
    }
}

/// One worker's native TLS policy, session domain, and transport parameters.
pub struct Authority<const DOMAIN: u8 = 0> {
    options: options::Options,
    config: RefCell<Arc<ServerConfig>>,
    capacity: capacity::Limit<{ early::CAPACITY }>,
    _bound: ThreadBound,
}

impl<const DOMAIN: u8> Authority<DOMAIN> {
    pub fn new(config: ServerConfig, opts: options::Options) -> Result<Self, errors::Connect> {
        Self::from_parts(config, opts, None)
    }

    pub fn with_early(
        config: ServerConfig,
        opts: options::Options,
        capacity: capacity::Limit<{ early::CAPACITY }>,
    ) -> Result<Self, errors::Connect> {
        Self::from_parts(config, opts, Some(capacity))
    }

    /// Future handshakes receive a fresh session domain for this policy.
    pub fn reconfigure(&self, config: ServerConfig) -> Result<(), errors::Connect> {
        let config = Self::prepare(config, self.capacity)?;
        self.config.replace(config);
        Ok(())
    }

    /// Rejects early data while retaining valid tickets for resumption.
    pub fn reject_early(&self) {
        let mut config = self.config.borrow_mut();
        if config.max_early_data_size != 0 {
            Arc::make_mut(&mut config).max_early_data_size = 0;
        }
    }

    pub(crate) fn config(&self) -> Arc<ServerConfig> {
        Arc::clone(&self.config.borrow())
    }

    pub(crate) const fn options(&self) -> &options::Options {
        &self.options
    }

    pub(crate) fn from_parts(
        mut config: ServerConfig,
        opts: options::Options,
        cap: Option<capacity::Limit<{ early::CAPACITY }>>,
    ) -> Result<Self, errors::Connect> {
        let capacity = match cap {
            Some(cap) => {
                config.max_early_data_size = u32::MAX;
                if config.send_tls13_tickets == 0 {
                    config.send_tls13_tickets = 1;
                }
                cap
            }
            None => capacity::Limit::<{ early::CAPACITY }>::fixed::<256>(),
        };
        Ok(Self {
            options: opts,
            config: RefCell::new(Self::prepare(config, capacity)?),
            capacity,
            _bound: ThreadBound::NEW,
        })
    }

    /// Bounds native session retention by the admitted replay quota.
    fn prepare(
        mut config: ServerConfig,
        capacity: capacity::Limit<{ early::CAPACITY }>,
    ) -> Result<Arc<ServerConfig>, errors::Connect> {
        if !matches!(config.max_early_data_size, 0 | u32::MAX) || config.ticketer.enabled() {
            return Err(errors::Connect::InvalidConfig);
        }
        config.session_storage = if config.send_tls13_tickets == 0 {
            Arc::new(NoServerSessionStorage {})
        } else {
            ServerSessionMemoryCache::new(capacity.get())
        };
        Ok(Arc::new(config))
    }
}

impl<const DOMAIN: u8> Authority<DOMAIN> {
    pub fn accept<'d, B: stream::Recv>(
        &self,
        ids: Ids,
    ) -> Result<conn::Machine<'d, DOMAIN, B, 0>, errors::Connect> {
        initial::Acceptor::new(ids, &self.options).try_owned::<DOMAIN, B, 0>(self.config(), None)
    }
}
