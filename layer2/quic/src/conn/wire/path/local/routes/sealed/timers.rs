use crate::{
    conn::{
        self,
        output::transmit::permit::{earliest, fit},
        wire::path::local::routes::{Notification, Slot, sealed::Row},
    },
    runtime::mux::{self, REAP_QUEUE},
    stream,
};
use o3::depot::{
    capacity,
    heap::keyed,
    map::Entry,
    queue::{indexed::fifo, links},
};
use std::time;

pub(super) struct Timers {
    pub(super) heap: keyed::raw::Table<
        links::Index,
        time::Instant,
        (),
        (),
        capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        false,
    >,
}

impl Timers {
    pub(super) fn refresh<'d, C, const DOMAIN: u8, B: stream::Recv, T>(
        &mut self,
        row: &mut Row<'_, Slot<'d, C, DOMAIN, B, T>>,
        retained: &mut u32,
        now: time::Instant,
        mode: conn::DeadlineMode,
        egress: Option<time::Instant>,
    ) {
        let reusable = row.epoch() != u32::MAX;
        let slot = row.get_mut();
        let state = slot.conn.protocol.egress.lifecycle.state;
        let due = if state.is_closing() {
            if slot.flags.notification != Notification::Retained && reusable {
                slot.flags.notification = Notification::Retained;
                *retained += 1;
            }
            if state.is_closed() {
                if row.rotate::<REAP_QUEUE>() == fifo::Membership::Detached {
                    self.update(row.index(), None, conn::DeadlineMode::Exact);
                }
                return;
            }
            Some(slot.conn.protocol.egress.lifecycle.deadline.unwrap_or(now))
        } else {
            let conn = &slot.conn;
            let recovery = fit::timer_deadline(conn);
            let path = conn.protocol.path.address.deadline();
            earliest(earliest(recovery, path), conn.peer.application_deadline)
        };
        let due = earliest(due, egress);
        if row.sync::<REAP_QUEUE>(false) == fifo::Membership::Linked && due.is_none() {
            return;
        }
        self.update(row.index(), due, mode);
    }

    pub(super) fn update(
        &mut self,
        index: links::Index,
        due: Option<time::Instant>,
        mode: conn::DeadlineMode,
    ) {
        let Ok(entry) = self.heap.try_entry(index) else {
            unreachable!("timer")
        };
        match (entry, due, mode) {
            (Entry::Vacant(row), Some(due), _) => {
                row.insert(due);
            }
            (Entry::Occupied(row), Some(due), conn::DeadlineMode::Earlier) => row.decrease(due),
            (Entry::Occupied(row), Some(due), conn::DeadlineMode::Exact) => {
                row.replace(due);
            }
            (Entry::Occupied(row), None, conn::DeadlineMode::Exact) => {
                row.remove();
            }
            _ => {}
        }
    }
}
