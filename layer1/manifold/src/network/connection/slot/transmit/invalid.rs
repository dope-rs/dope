use dope_core::io::transfer;
use send::reclaim;

use crate::network::connection::{duplex, event};
use crate::network::connection::duplex::sending;
use crate::network::wire::send;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Invalid {
    Excess {
        actual: transfer::Len,
        maximum: transfer::Len,
        source: event::SendSource,
    },
    Origin {
        actual: Option<event::SendSource>,
        expected: Option<event::SendSource>,
    },
    Overflow(reclaim::Overflow),
    Egress(dope_net::link::egress::Invalid),
    SettleStale,
}

impl From<sending::Invalid> for Invalid {
    fn from(error: sending::Invalid) -> Self {
        match error {
            sending::Invalid::Excess {
                sent,
                limit,
                origin,
            } => Self::Excess {
                actual: sent,
                maximum: limit,
                source: origin,
            },
        }
    }
}

impl From<duplex::QueueError> for Invalid {
    fn from(error: duplex::QueueError) -> Self {
        match error {
            duplex::QueueError::Origin { actual, expected } => Self::Origin { actual, expected },
            duplex::QueueError::Overflow(error) => Self::Overflow(error),
        }
    }
}
