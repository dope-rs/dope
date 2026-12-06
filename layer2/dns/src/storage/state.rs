use dope::runtime::civil;
use lookup::{create, refresh};
use o3::base::cell::region;
use storage::queries;

use crate::{Target, lookup, storage};

/// Driver-owned DNS state built from a [`storage::Plan`].
pub struct State<'s, 'd, const LANES: usize, const ADDRESSES: usize> {
    pub(crate) queries: queries::Queries<'s, 'd, LANES, ADDRESSES>,
    pub(in crate::storage) clock: civil::Anchor<'d>,
}

impl<'s, 'd, const LANES: usize, const ADDRESSES: usize> State<'s, 'd, LANES, ADDRESSES> {
    pub(crate) fn discovery<P: refresh::Policy, B>(
        &self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        target: Target,
        bound: B,
    ) -> Result<lookup::Discovery<'_, 's, 'd, P, LANES, ADDRESSES, B>, create::Error> {
        let Target { host, port } = target;
        let source = match host {
            crate::Host::Address(address) => lookup::Source::Literal(address),
            crate::Host::Name(name) => {
                let Some(lane) = self.queries.claim(token) else {
                    return Err(create::Error::LaneCapacity {
                        target: Target {
                            host: crate::Host::Name(name),
                            port,
                        },
                        capacity: LANES,
                    });
                };
                lookup::Source::Query { name, lane }
            }
        };
        Ok(lookup::Discovery::new(
            source,
            port,
            &self.queries.config.refresh,
            self.clock,
            bound,
        ))
    }
}
