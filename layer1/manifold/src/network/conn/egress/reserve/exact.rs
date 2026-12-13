use crate::network::conn::egress::{
    credit,
    metadata::pool::Taken,
    reserve::{Lane, demand},
};
use dope_core::driver::schedule::ready;
use dope_net::link::egress::{Geometry, Tickets, lane};
use o3::{base::cell::region, depot::arena::linked::row};
use std::task;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Failure {
    Tickets {
        lane: lane::Lane,
        cause: Tickets,
    },
    Lane {
        lane: lane::Lane,
        geometry: Geometry,
    },
    Storage {
        lane: lane::Lane,
        geometry: Geometry,
    },
}

type Reservation<'q, 'd, T, K, D> = Result<Taken<'q, 'd, T, K, credit::Ready<'d>, D>, Failure>;

pub(crate) fn poll<'q, 'd, T, K: Copy, D: demand::Mode>(
    queue: Lane<'q, 'd, T, K, D>,
    cells: &mut region::Cells<region::Identity<'d>>,
    geometry: Geometry,
    target: ready::Target<'d>,
) -> task::Poll<Reservation<'q, 'd, T, K, D>> {
    let result = queue
        .row
        .poll_one(cells, geometry.resident().raw(), target.key());
    task::Poll::Ready(match task::ready!(result) {
        Ok(slot) => Ok(Taken(slot)),
        Err(row::Failure::Tickets(_)) => Err(Failure::Tickets {
            lane: queue.lane(),
            cause: Tickets,
        }),
        Err(row::Failure::Storage(_)) => Err(Failure::Storage {
            lane: queue.lane(),
            geometry,
        }),
    })
}
