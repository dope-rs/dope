pub(super) mod raw;

use crate::conn::wire::tls::ciphers;
use crate::wire::packet::kind;

pub(in crate::conn::output::transmit) trait LongKind:
    kind::Long + Sized
{
    const SPACE: crate::conn::Epoch;

    fn write_key<'key>(state: &'key ciphers::State) -> Option<&'key ciphers::LongWrite<Self>>;
}

impl LongKind for kind::Initial {
    const SPACE: crate::conn::Epoch = crate::conn::Epoch::Initial;

    fn write_key<'key>(state: &'key ciphers::State) -> Option<&'key ciphers::LongWrite<Self>> {
        state.long.initial()
    }
}

impl LongKind for kind::Handshake {
    const SPACE: crate::conn::Epoch = crate::conn::Epoch::Handshake;

    fn write_key<'key>(state: &'key ciphers::State) -> Option<&'key ciphers::LongWrite<Self>> {
        state.long.handshake()
    }
}

impl LongKind for kind::ZeroRtt {
    const SPACE: crate::conn::Epoch = crate::conn::Epoch::Application;

    fn write_key<'key>(state: &'key ciphers::State) -> Option<&'key ciphers::LongWrite<Self>> {
        state.long.early()
    }
}
