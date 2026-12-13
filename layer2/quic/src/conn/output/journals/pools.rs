use crate::conn::{
    self,
    output::{Count, control::revision, journals},
};
use journals::{Data, Meta, Reservation, Stream};
use o3::depot::{arena::linked, array::Index, capacity};

type Store = linked::Stacks<Data, Meta, revision::Key, Stream, 3>;

pub(in crate::conn::output) struct Pools {
    pub(super) store: Store,
}

impl Pools {
    pub(super) fn new(limits: [capacity::Count; 3], controls: u16, streams: u16) -> Self {
        Self {
            store: Store::new(limits, controls, streams),
        }
    }

    pub(super) fn reserve(
        &mut self,
        lane: Index<3>,
        demand: journals::Demand,
    ) -> Result<Reservation<'_>, capacity::Reason> {
        self.store.reserve(
            lane,
            [demand.controls.get(), demand.streams.get()],
            conn::BATCH_FLOOR,
        )
    }

    pub(in crate::conn::output) fn budget(&self) -> journals::Demand {
        let (controls, streams) = self.store.available();
        journals::Demand {
            controls: Count::limit(
                controls
                    .saturating_sub(conn::PACKET_CONTROL_CAPACITY)
                    .min(conn::PACKET_CONTROL_CAPACITY),
            ),
            streams: Count::limit(streams.saturating_sub(conn::RECOVERY_STREAM_LIMIT)),
        }
    }

    pub(in crate::conn::output) fn has_room(&self, controls: usize, streams: usize) -> bool {
        let (first, second) = self.store.available();
        first >= controls && second >= streams
    }

    pub(super) fn resident(&self) -> usize {
        self.store.resident()
    }
}

const _: () = assert!(size_of::<Pools>() == 13 * size_of::<usize>());
