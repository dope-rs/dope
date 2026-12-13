use crate::conn::output::{control, delivery};
use control::journal::storage::{Active, Status, Version};

pub(super) struct Lanes {
    counts: [u16; control::LANE_COUNT],
    pub(super) bits: u16,
    pub(super) ready: u16,
}

impl Lanes {
    pub(super) const fn new() -> Self {
        Self {
            counts: [0; control::LANE_COUNT],
            bits: 0,
            ready: 0,
        }
    }

    fn retain(&mut self, lane: control::Lane) {
        *lane.bind_mut(&mut self.counts) += 1;
        self.bits |= lane.bit();
    }

    pub(super) fn insert(&mut self, lane: Option<control::Lane>) {
        if let Some(lane) = lane {
            self.retain(lane);
            self.ready |= lane.bit();
        }
    }

    fn release(&mut self, lane: control::Lane) {
        let count = lane.bind_mut(&mut self.counts);
        *count -= 1;
        if *count == 0 {
            self.bits &= !lane.bit();
        }
    }

    pub(super) fn sent(&mut self, row: &Active<'_>, lane: Option<control::Lane>) {
        if let Some(lane) = lane
            && row.is_empty(lane.0.widen())
        {
            self.ready &= !lane.bit();
        }
    }

    pub(super) fn queue(&mut self, row: &mut Active<'_>, lane: Option<control::Lane>) {
        if let Some(lane) = lane {
            row.transfer(lane.0.widen());
            self.ready |= lane.bit();
        } else {
            let _ = row.detach();
        }
    }

    pub(super) fn replace(
        &mut self,
        mut row: Active<'_>,
        next: Version,
        record: delivery::Control,
    ) {
        let view = row.view();
        let old = control::kind(&view.get().record);
        let new = control::kind(&record);
        let queued = matches!(view.get().status, Status::Queued);
        if !queued || old != new {
            self.queue(&mut row, new);
            if queued {
                self.sent(&row, old);
            }
            if old != new {
                if let Some(old) = old {
                    self.release(old);
                }
                if let Some(new) = new {
                    self.retain(new);
                }
            }
        }
        let slot = row.get_mut();
        slot.revision = next;
        slot.record = record;
        slot.status = Status::Queued;
    }

    pub(super) fn remove(&mut self, row: Active<'_>) {
        let view = row.view();
        if let Some(lane) = control::kind(&view.get().record) {
            self.release(lane);
            if matches!(view.get().status, Status::Queued)
                && view.adjacent::<true>().is_none()
                && view.adjacent::<false>().is_none()
            {
                self.ready &= !lane.bit();
            }
        }
        row.discard();
    }
}
