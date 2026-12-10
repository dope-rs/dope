use crate::network::conn::egress::{credit, metadata, metadata::pool::store, reserve::demand};
use credit::Access as _;
use dope_core::driver::schedule::ready;
use dope_net::link::egress::{Geometry, Tickets, data::position, lane};
use o3::base::cell::region;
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

pub(crate) fn poll<'q, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
    queue: metadata::Queue<'q, 'd, T, K, credit::Ready<'d>, D, P>,
    token: &mut region::Token<region::Identity<'d>>,
    geometry: Geometry,
    target: ready::Target<'d>,
) -> task::Poll<Result<store::Taken<'q, 'd, T, K, P>, Failure>> {
    let queued = credit::Queued::one(geometry.resident());
    let lane = credit::Lane::new(queue);
    let granted = credit::Ready::poll(token, lane, queued, target);
    if granted
        .map_err(|cause| Failure::Tickets {
            lane: queue.lane,
            cause,
        })?
        .is_pending()
    {
        return task::Poll::Pending;
    }
    task::Poll::Ready(queue.pool.store.take_one(token).ok_or_else(|| {
        credit::Ready::refund(token, lane, lane.account(), queued.amount());
        Failure::Storage {
            lane: queue.lane,
            geometry,
        }
    }))
}
