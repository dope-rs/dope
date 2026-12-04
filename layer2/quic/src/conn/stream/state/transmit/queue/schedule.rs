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

    pub(in crate::conn::stream::state::transmit) fn snapshot(
        &mut self,
        core: &mut Core,
        out: &mut Vec<Handle>,
        left: &mut u32,
        control: &mut control::State,
        peer: &peer::Peer,
        mut quota: usize,
        permit: bool,
        admit: &Local,
    ) -> Result<(), control::Admission> {
        let local = admit.next[0].initiator();
        let allowed = admit.all_allowed();
        out.clear();
        if self.waiting & CONTROL != 0 && permit && control.storage.available().raw() != 0 {
            self.dirty = true;
            self.waiting &= !CONTROL;
        }
        if self.readmit == 0 && mem::take(&mut self.recheck) {
            self.readmit = core.slot_count();
            self.waiting = 0;
        }
        let recheck = self.readmit.min(conn::STREAM_SCHEDULE_WORK_LIMIT as u32);
        for _ in 0..recheck {
            self.readmit -= 1;
            let Some(mut entry) = core.bind_at(self.readmit) else {
                continue;
            };
            if allowed || admit.allows(streams::Relative::new(entry.id(), local)) {
                self.reconcile(entry.get().work(peer, control, permit), &mut entry);
            } else {
                self.waiting |= mask(entry.id().direction());
                entry.set_active(false);
            }
        }
        if *left == 0 {
            if !mem::take(&mut self.dirty) {
                return Ok(());
            }
            *left = core.restart();
        }
        quota = quota.min(control.storage.available().get());
        let work = (*left as usize).min(conn::STREAM_SCHEDULE_WORK_LIMIT);
        for _ in 0..work {
            let Some(mut active) = core.active() else {
                *left = 0;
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
                                self.waiting |= CONTROL;
                            } else {
                                self.dirty = true;
                            }
                        }
                        false
                    }
                    None => {
                        out.push(Handle::from_storage(active.handle()));
                        false
                    }
                }
            } else {
                self.waiting |= mask(id.direction());
                true
            };
            let wrapped = active.advance();
            if remove {
                active.deactivate();
            }
            *left -= 1;
            if wrapped.is_break() {
                *left = 0;
                break;
            }
        }
        Ok(())
    }
}
