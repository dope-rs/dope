use dope_core::io::transfer;
use dope_net::link::egress;

use crate::network::conn::event;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Invalid {
    Cursor {
        offset: transfer::Len,
    },
    Excess {
        actual: transfer::Len,
        maximum: transfer::Len,
        source: event::SendSource,
    },
    Egress(egress::Invalid),
    SettleStale,
}
