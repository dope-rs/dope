use crate::conn::stream::state::transmit::queue::{
    CONTROL, Core, Handle, Map, Phase, Slot, Work, mask,
};
use crate::conn::{
    self,
    output::{control, delivery},
    stream::state::{Local, streams, transmit::peer},
};
use std::{mem, num::NonZero};

#[repr(C)]
#[derive(Default)]
pub(in crate::conn::stream::state::transmit) struct Schedule {
    pub(super) dirty: bool,
    recheck: bool,
    waiting: u8,
    phase: u8,
    readmit: u32,
    remaining: u32,
    pub(in crate::conn::stream::state::transmit) start: u8,
    pub(in crate::conn::stream::state::transmit) consumed: bool,
}

impl Schedule {
    fn reconcile(&mut self, work: Work, slot: &mut Slot<'_>) {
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
        pending: bool,
        control: &control::State,
        permit: bool,
    ) -> bool {
        self.remaining != 0
            || pending
            || self.readmit != 0
            || self.recheck
            || (core.length() != 0
                && (self.dirty
                    || (self.waiting & CONTROL != 0
                        && permit
                        && control.storage.available().raw() != 0)))
    }
}

pub(in crate::conn::stream::state::transmit) fn snapshot(
    map: &mut Map<'_>,
    window: &mut Vec<Handle>,
    peer: &peer::Peer,
    control: &mut control::State,
    (work, permit): (usize, bool),
    admit: &Local,
) -> Result<(), control::Admission> {
    const {
        assert!(conn::STREAM_SCHEDULE_WORK_LIMIT <= u8::MAX as usize + 1);
    }
    let core = &mut map.core;
    let schedule = &mut map.storage.data.schedule;
    if !schedule.consumed && !window.is_empty() {
        return Ok(());
    }
    for handle in &*window {
        let Some(mut entry) = core.occupied(handle.0) else {
            continue;
        };
        schedule.reconcile(entry.get().work(peer, control, permit), &mut entry);
    }
    schedule.consumed = false;
    window.clear();
    let local = admit.next[0].initiator();
    let allowed = admit.all_allowed();
    let room = control.storage.available().get();
    if schedule.waiting & CONTROL != 0 && permit && room != 0 {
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
            schedule.reconcile(entry.get().work(peer, control, permit), &mut entry);
        } else {
            schedule.waiting |= mask(entry.id().direction());
            entry.set_active(false);
        }
    }
    if schedule.remaining == 0 && mem::take(&mut schedule.dirty) {
        schedule.remaining = core.restart();
    }
    let mut quota = work.min(room);
    let mut result = Ok(());
    for _ in 0..(schedule.remaining as usize).min(conn::STREAM_SCHEDULE_WORK_LIMIT) {
        let Some(mut active) = core.active() else {
            schedule.remaining = 0;
            break;
        };
        let id = active.id();
        let remove = if allowed || admit.allows(streams::Relative::new(id, local)) {
            match active.get_mut().deferred() {
                Some((phase, code, size)) if quota != 0 => {
                    let owner = match control
                        .storage
                        .try_insert(delivery::Control::ResetStream(id, code, size))
                    {
                        Ok(owner) => owner,
                        Err(error) => {
                            result = Err(error);
                            break;
                        }
                    };
                    *phase = Phase::Reset { code, owner };
                    quota -= 1;
                    true
                }
                Some(_) => {
                    if permit {
                        if room <= work {
                            schedule.waiting |= CONTROL;
                        } else {
                            schedule.dirty = true;
                        }
                    }
                    false
                }
                None => {
                    window.push(Handle::from_storage(active.handle()));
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
        schedule.remaining -= 1;
        if wrapped.is_break() {
            schedule.remaining = 0;
            break;
        }
    }
    schedule.start = match NonZero::new(window.len()) {
        Some(len) => (usize::from(schedule.phase) % len) as u8,
        None => 0,
    };
    if schedule.remaining == 0 {
        schedule.phase = if core.length() == 0 {
            0
        } else {
            schedule.phase.wrapping_add(1)
        };
    }
    result
}
