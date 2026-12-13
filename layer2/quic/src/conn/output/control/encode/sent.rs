use crate::conn::{
    output::control::{
        encode::Written,
        probe::{self, split},
    },
    wire::path::local,
};
use o3::depot::array;

#[derive(Clone, Copy)]
pub(in crate::conn::output) enum Sent {
    None,
    Handshake,
    DataBlocked,
    Local(array::Index<{ crate::conn::MAX_ACTIVE_CONNECTION_IDS }>),
    Challenge(probe::Position),
    Response(probe::Position),
}

impl Sent {
    pub(in crate::conn::output) fn into(
        self,
        probes: &mut probe::State,
        local: &mut local::State,
        rest: &mut [Written],
        bytes: usize,
    ) {
        match self {
            Sent::None | Sent::Handshake | Sent::DataBlocked => {}
            Sent::Local(index) => local.publish(index),
            Sent::Challenge(index) => split::challenge(probes, index, bytes),
            Sent::Response(index) => {
                if let Some(moved) = split::response(probes, index) {
                    for next in rest {
                        if let Sent::Response(index) = &mut next.sent {
                            moved.apply(index);
                        }
                    }
                }
            }
        }
    }
}
