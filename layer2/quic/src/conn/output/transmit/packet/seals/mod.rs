pub(super) mod raw;

use crate::conn::wire::tls::ciphers;
use crate::proto::recovery::numbers::Space;
use crate::wire::packet::kind;

pub(in crate::conn::output::transmit) trait LongKind:
    kind::Long + Space + Sized
{
    fn write_key(state: &ciphers::State) -> Option<&ciphers::LongWrite<Self>>;
}

impl LongKind for kind::Initial {
    fn write_key(state: &ciphers::State) -> Option<&ciphers::LongWrite<Self>> {
        state.long.initial()
    }
}

impl LongKind for kind::Handshake {
    fn write_key(state: &ciphers::State) -> Option<&ciphers::LongWrite<Self>> {
        state.long.handshake()
    }
}

impl LongKind for kind::ZeroRtt {
    fn write_key(state: &ciphers::State) -> Option<&ciphers::LongWrite<Self>> {
        state.long.early()
    }
}
