use crate::conn::{
    self,
    life::options::capacity,
    wire::crypto::tx::{
        self,
        stores::{Acknowledged, Flight, Key},
    },
};
use o3::{
    alloc,
    base::num::Generation,
    depot::{array::Index, map::keyed},
};

pub(in crate::conn) mod prepared;

type Route = Index<3>;
type Rows = keyed::Buckets<tx::Crypto, Generation, Flight, 2, 3, 1>;
const READY: Index<2> = Index::at::<0>();
const FLIGHT: Index<2> = Index::at::<1>();

fn route(epoch: conn::Epoch) -> Route {
    *epoch.bind(&[Route::at::<0>(), Route::at::<1>(), Route::at::<2>()])
}

pub(in crate::conn) struct Set {
    rows: Rows,
}

impl Set {
    pub(in crate::conn::wire::crypto::tx) fn try_new(
        limit: capacity::Capacity<capacity::Crypto>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            rows: Rows::try_new(limit.get())?,
        })
    }

    pub(in crate::conn::wire::crypto::tx) fn ready(
        &self,
        epoch: conn::Epoch,
    ) -> Option<&tx::Crypto> {
        Some(self.rows.end::<false>(route(epoch), READY)?.get())
    }

    pub(in crate::conn) fn arm_probes(&mut self, epoch: conn::Epoch) {
        self.rows.arm(route(epoch), FLIGHT);
    }

    pub(in crate::conn::wire::crypto::tx) fn acknowledge(
        &mut self,
        handle: Key,
    ) -> Option<Acknowledged> {
        let mut row = self.rows.occupied(handle.delivery()).ok()?;
        let route = row.detach()?;
        row.get_mut().carriers = 0;
        let mut reclaim = None;
        let mut head = self.rows.head(route);
        while let Some(entry) = head {
            let view = entry.view();
            if view.is_linked() {
                break;
            }
            reclaim = Some(view.get().end());
            head = entry.discard_next();
        }
        Some(Acknowledged {
            epoch: *route.get(&conn::Epoch::ALL),
            reclaim,
        })
    }

    pub(in crate::conn::wire::crypto::tx) fn clear(&mut self, epoch: conn::Epoch) {
        self.rows.clear(route(epoch));
    }

    pub(in crate::conn) fn lose(&mut self, handle: Key) {
        let Ok(mut row) = self.rows.occupied(handle.delivery()) else {
            return;
        };
        let record = row.get_mut();
        let Some(left) = record.carriers.checked_sub(1) else {
            return;
        };
        record.carriers = left;
        if left == 0 {
            row.transfer(READY);
        }
    }
}

const _: () = {
    assert!(Rows::SLOT_SIZE == 6 * size_of::<usize>());
    assert!(size_of::<Set>() == 14 * size_of::<usize>());
};
