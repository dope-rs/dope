use o3::depot::{self, array, index::Initialized};

use crate::conn::output::control::{encode::Written, probe};
use crate::conn::wire::path::local;

#[derive(Clone, Copy)]
pub(in crate::conn) enum Sent {
    None,
    Handshake,
    DataBlocked,
    Local(array::Index<{ crate::conn::MAX_ACTIVE_CONNECTION_IDS }>),
    Challenge(probe::Position),
    Response(probe::Position),
}

impl Sent {
    /// # Safety
    /// Encoded slots stay initialized in their original stores; ready indices reflect all compactions.
    /// `rest` is the same packet's complete unread suffix of distinct selected controls.
    pub(in crate::conn) unsafe fn into(
        self,
        probes: &mut probe::State,
        local: &mut local::State,
        rest: &mut [Written],
        bytes: usize,
    ) {
        match self {
            Sent::None | Sent::Handshake | Sent::DataBlocked => {}
            Sent::Local(index) => {
                unsafe { depot::raw::Proof::<_, Initialized<()>>::new((local, index)) }.into()
            }
            Sent::Challenge(index) => unsafe { probe::raw::challenge(probes, index, bytes) },
            Sent::Response(index) => {
                let moved = unsafe { probe::raw::response(probes, index) };
                if let Some(moved) = moved {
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
