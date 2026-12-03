use dope_core::io::transfer;

use crate::network::conn::event;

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
