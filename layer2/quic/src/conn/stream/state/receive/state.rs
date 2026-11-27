use std::mem;

use crate::conn::output::control::{self, kind};
use crate::conn::stream;
use crate::conn::stream::resident::slot::store::recv;
use crate::conn::stream::state::receive::{self, credits};
use control::owner;
use recv::map;

pub(in crate::conn) struct State<B: crate::stream::Recv> {
    pub(in crate::conn) map: map::Map<B>,
    pub(in crate::conn) connection_window: credits::Flow,
    pub(in crate::conn) initial_stream_data: receive::Limits,
    pub(in crate::conn) max_data: Option<owner::Key<kind::MaxData>>,
}

pub(in crate::conn) struct Status<'state, 'd, B: crate::stream::Recv> {
    state: &'state stream::State<'d, B>,
}

impl<'state, 'd, B: crate::stream::Recv> Status<'state, 'd, B> {
    pub(in crate::conn) fn new(state: &'state stream::State<'d, B>) -> Self {
        Self { state }
    }

    pub(in crate::conn) fn has_ctrl(&self) -> bool {
        let map = &self.state.receive.map;
        map.meta().has_ctrl()
            || map.has_work()
            || self.state.receive.connection_window.pending().is_some()
    }

    pub(in crate::conn) fn can_ctrl(&self, ctrl: &control::Pending) -> bool {
        self.has_ctrl() && ctrl.available().raw() != 0
    }
}

const _: () = assert!(
    mem::size_of::<Status<'_, '_, Vec<u8>>>()
        == mem::size_of::<usize>()
);
