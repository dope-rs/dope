use dope_core::io::transfer;

use crate::network::connection::event;
use crate::network::connection::duplex::sending;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Invalid {
    Excess {
        actual: transfer::Len,
        maximum: transfer::Len,
        source: event::SendSource,
    },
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
