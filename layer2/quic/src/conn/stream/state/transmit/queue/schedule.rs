use crate::conn::stream::state::transmit::queue::{CONTROL, Core, Handle, Phase, Slot, Work, mask};
use crate::conn::{
    self,
    output::{control, delivery},
    stream::state::{Local, streams, transmit::peer},
};
use std::mem;

#[repr(C)]
#[derive(Default)]
pub(in crate::conn::stream::state::transmit) struct Schedule {
    pub(super) dirty: bool,
    recheck: bool,
    waiting: u8,
    readmit: u32,
}

impl Schedule {
    fn reconcile<P>(&mut self, work: Work, slot: &mut Slot<'_, P>) {
        let active = match work {
            Work::Ready => {
                self.dirty = true;
                true
            }
            Work::Control(reason) => {
                self.waiting |= reason;
                true
            }
            Work::Blocked(reason) => {
                self.waiting |= reason;
                false
            }
        };
        slot.set_active(active);
    }

    pub(in crate::conn::stream::state::transmit) fn wake(&mut self, reason: u8) {
        self.recheck |= self.waiting & reason != 0;
    }

    pub(in crate::conn::stream::state::transmit) fn has_work(
        &self,
        core: &Core,
        control: &control::State,
        permit: bool,
    ) -> bool {
        self.readmit != 0
            || self.recheck
            || (core.length() != 0
                && (self.dirty
                    || (self.waiting & CONTROL != 0
                        && permit
                        && control.storage.available().raw() != 0)))
    }

    pub(in crate::conn::stream::state::transmit) fn retain(
        &mut self,
        core: &mut Core,
        window: &[Handle],
        peer: &peer::Peer,
        control: &control::State,
        permit: bool,
    ) {
        for handle in window {
            let Some(mut entry) = core.occupied(handle.0) else {
                continue;
            };
            self.reconcile(entry.get().work(peer, control, permit), &mut entry);
        }
    }
}

impl crate::conn::stream::state::transmit::State<'_> {
    pub(in crate::conn::stream::state::transmit) fn fill_snapshot(
        &mut self,
        control: &mut control::State,
        mut quota: usize,
        permit: bool,
        admit: &Local,
    ) -> Result<(), control::Admission> {
        let schedule = &mut self.map.data.schedule;
        let core = &mut self.map.core;
        let local = admit.next[0].initiator();
        let allowed = admit.all_allowed();
        self.scratch_pending.clear();
        if schedule.waiting & CONTROL != 0 && permit && control.storage.available().raw() != 0 {
            schedule.dirty = true;
            schedule.waiting &= !CONTROL;
        }
        if schedule.readmit == 0 && mem::take(&mut schedule.recheck) {
            schedule.readmit = core.slot_count();
            schedule.waiting = 0;
        }
        let recheck = schedule
            .readmit
            .min(conn::STREAM_SCHEDULE_WORK_LIMIT as u32);
        for _ in 0..recheck {
            schedule.readmit -= 1;
            let Some(mut entry) = core.bind_at(schedule.readmit) else {
                continue;
            };
            if allowed || admit.allows(streams::Relative::new(entry.id(), local)) {
                schedule.reconcile(entry.get().work(&self.peer, control, permit), &mut entry);
            } else {
                schedule.waiting |= mask(entry.id().direction());
                entry.set_active(false);
            }
        }
        if self.schedule_remaining == 0 {
            if !mem::take(&mut schedule.dirty) {
                return Ok(());
            }
            self.schedule_remaining = core.restart();
        }
        quota = quota.min(control.storage.available().get());
        let work = (self.schedule_remaining as usize).min(conn::STREAM_SCHEDULE_WORK_LIMIT);
        for _ in 0..work {
            let Some(mut active) = core.active() else {
                self.schedule_remaining = 0;
                break;
            };
            let id = active.id();
            let remove = if allowed || admit.allows(streams::Relative::new(id, local)) {
                match active.get_mut().deferred() {
                    Some((phase, code, size)) if quota != 0 => {
                        let owner = control
                            .storage
                            .try_insert(delivery::Control::ResetStream(id, code, size))?;
                        *phase = Phase::Reset { code, owner };
                        quota -= 1;
                        true
                    }
                    Some(_) => {
                        if permit {
                            if control.storage.available().raw() == 0 {
                                schedule.waiting |= CONTROL;
                            } else {
                                schedule.dirty = true;
                            }
                        }
                        false
                    }
                    None => {
                        self.scratch_pending
                            .push(Handle::from_storage(active.handle()));
                        false
                    }
                }
            } else {
                schedule.waiting |= mask(id.direction());
                true
            };
            let wrapped = active.advance();
            if remove {
                active.deactivate();
            }
            self.schedule_remaining -= 1;
            if wrapped.is_break() {
                self.schedule_remaining = 0;
                break;
            }
        }
        Ok(())
    }
}
