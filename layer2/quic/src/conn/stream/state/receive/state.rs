use crate::conn::output::control::{self, kind};
use crate::conn::stream::resident::slot::store::recv;
use crate::conn::stream::state::receive::{self, credits};
use control::{journal::storage::changes, owner};
use recv::map;

pub(in crate::conn) struct State<B: crate::stream::Recv> {
    pub(in crate::conn) map: map::Map<B>,
    pub(in crate::conn) connection_window: credits::Flow,
    pub(in crate::conn) initial_stream_data: receive::Limits,
    pub(in crate::conn) max_data: Option<owner::Key<kind::MaxData>>,
}

impl<B: crate::stream::Recv> State<B> {
    pub(in crate::conn) fn has_ctrl(&self, ctrl: &control::State) -> bool {
        let map = &self.map;
        if map.meta().has_ctrl() || map.core.has_work() {
            return true;
        }
        let Some(limit) = self.connection_window.pending() else {
            return false;
        };
        changes::has_change(ctrl, self.max_data, limit)
    }

    pub(in crate::conn) fn can_ctrl(&self, ctrl: &control::State) -> bool {
        self.has_ctrl(ctrl) && ctrl.storage.available().raw() != 0
    }
}
