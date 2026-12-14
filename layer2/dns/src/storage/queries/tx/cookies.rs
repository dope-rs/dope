use std::ops::ControlFlow;

use crate::{config, lookup::error, net::entropy, storage::queries::tx::Epoch, wire::cookies};

pub(in crate::storage::queries) struct Cookies {
    generation: Epoch,
    retired: Epoch,
    values: [Option<Pair>; config::MAX_SERVERS],
}

/// The exact expected response cookie and its cache-retirement ordering.
#[derive(Clone, Copy)]
pub(in crate::storage::queries) struct Cookie {
    client: cookies::Client,
    generation: Epoch,
}

impl Cookie {
    pub(in crate::storage::queries) const fn client(self) -> cookies::Client {
        self.client
    }
}

#[derive(Clone, Copy)]
struct Pair {
    cookie: Cookie,
    server: cookies::Server,
}

impl Cookies {
    pub(in crate::storage::queries::tx) const fn new() -> Self {
        Self {
            generation: Epoch::ZERO,
            retired: Epoch::ZERO,
            values: [None; config::MAX_SERVERS],
        }
    }

    /// Unassociated requests retain distinct, checked permutation inputs.
    pub(in crate::storage::queries::tx) fn issue(
        &mut self,
        server: crate::ServerIndex,
        random: &entropy::Datagram<'_>,
    ) -> Result<(Cookie, Option<&cookies::Server>), error::Identity> {
        if let Some(pair) = server.get(&self.values) {
            return Ok((pair.cookie, Some(&pair.server)));
        }
        let next = self.generation.try_next()?;
        let client = random.cookie(next.cookie(server));
        self.generation = next;
        Ok((
            Cookie {
                client,
                generation: next,
            },
            None,
        ))
    }

    pub(in crate::storage::queries::tx) fn clear(&mut self) {
        self.values.fill(None);
        self.retired = self.generation;
    }

    pub(in crate::storage::queries) fn cache(
        &mut self,
        cookie: Cookie,
        server: crate::ServerIndex,
        value: cookies::Server,
    ) -> ControlFlow<()> {
        if cookie.generation <= self.retired {
            return ControlFlow::Break(());
        }
        *server.get_mut(&mut self.values) = Some(Pair {
            cookie,
            server: value,
        });
        ControlFlow::Continue(())
    }
}
