pub(super) mod sealed;

use crate::conn::stream::state::transmit::{
    self,
    log::{self, journal},
};
use crate::conn::wire::tls::ciphers;
use crate::proto::recovery::numbers::Space;
use crate::wire::{frame, packet::kind};
use o3::buffer::{self, write};
use o3::depot::array;
use std::ops::ControlFlow;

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

pub(super) fn probe<L: buffer::raw::Length, const S: usize>(
    state: &mut transmit::State<'_>,
    streams: &mut array::Vec<journal::Entry, S>,
    out: &mut write::raw::Slice<'_, &mut L, L>,
    limit: usize,
    elicit: bool,
) -> ControlFlow<()> {
    log::probe(state, streams, out, limit);
    if !elicit && streams.is_empty() {
        if out.len() >= limit {
            return ControlFlow::Break(());
        }
        frame::Writer::write(out, [&[frame::TYPE_PING]]);
    }
    ControlFlow::Continue(())
}
