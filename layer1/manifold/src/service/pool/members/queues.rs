use dope_core::driver::schedule::clock;
use o3::{
    alloc,
    depot::{arena::slab::key, capacity, heap, queue::round::set},
};

use crate::service::{
    health,
    pool::members::{Idle, Member, Occupied, Ready, Target, Unlinked, Update},
};

type Heap<'d> = alloc::raw::Block<
    heap::raw::Capacity<(key::Handle<Member>, clock::Deadline<'d>), u32, (), capacity::Count, true>,
    u32,
>;

pub(in crate::service::pool) struct Queue<'d> {
    retries: Heap<'d>,
}

impl<'d> Queue<'d> {
    pub(super) fn try_new(limit: capacity::Count) -> Result<Self, heap::Error> {
        Ok(Self {
            retries: heap::raw::Capacity::try_new(limit)?.allocate()?,
        })
    }

    pub(super) fn pop_ready(&mut self, now: clock::Moment<'d>) -> Option<key::Handle<Member>> {
        if self.retry_at().is_none_or(|at| at > now) {
            return None;
        }
        // SAFETY: the same initialized minimum is due. The joint Set owner keeps
        // its Backoff member live until this retry is removed and promotion ends.
        Some(unsafe { heap::raw::Source::remove(&mut self.retries, 0) }.0)
    }

    pub(super) fn fail<I, A>(
        &mut self,
        member: Occupied<'_, I, A>,
        target: Target,
        backoff: &mut health::Backoff,
        now: clock::Moment<'d>,
    ) -> Update {
        if !member.get().health.matches(target) {
            return Update::Ignored;
        }
        let mut member = match member.state() {
            set::State::Ready(entry) if entry.get().health.ready == Ready::Healthy => {
                entry.remove()
            }
            set::State::Idle(entry) if matches!(entry.get().health.idle, Idle::Probing) => entry,
            _ => return Update::Ignored,
        };
        let deadline = backoff.retry_at(&mut member.get_mut().health.failures, now);
        let key = member.key();
        // SAFETY: this healthy or probing member has no retry. Its absence leaves
        // one slot in the heap allocated for exactly the same domain.
        unsafe {
            heap::raw::Source::append(&mut self.retries, (key, deadline));
        }
        member.get_mut().health.idle = Idle::Backoff;
        Update::Applied
    }

    pub(super) fn release<I, A>(&mut self, member: &mut Unlinked<'_, I, A>) -> Idle {
        let idle = member.get().health.idle;
        if let Idle::Backoff = idle {
            let key = member.key();
            // SAFETY: Backoff is published only after this member's retry is inserted.
            // The exclusive resident and heap borrows prevent retirement or reuse.
            let position = unsafe { self.retries.position(key) };
            // SAFETY: the same Backoff proof retains this exact live reverse position.
            unsafe {
                heap::raw::Source::remove(&mut self.retries, position as usize);
            }
            member.get_mut().health.idle = Idle::Exhausted;
        }
        idle
    }

    pub(super) fn reorder<I, A>(entry: Occupied<'_, I, A>) {
        if let set::State::Ready(entry) = entry.state() {
            entry.requeue();
        }
    }

    pub(super) fn remove<'a, I, A>(&mut self, entry: Occupied<'a, I, A>) -> Unlinked<'a, I, A> {
        match entry.state() {
            set::State::Ready(entry) => entry.remove(),
            set::State::Idle(mut entry) => {
                self.release(&mut entry);
                entry
            }
        }
    }

    /// A reserved replacement consumes the old retry before changing its generation.
    pub(super) fn retire(&mut self, key: key::Handle<Member>) {
        // SAFETY: the reserved replacement retains this queue's original index domain.
        let position = unsafe { self.retries.position(key) };
        if position == u32::MAX {
            return;
        }
        // SAFETY: a nonempty reverse position names an initialized dense entry.
        let current = unsafe { self.retries.heap_value(position as usize) };
        if current.0 == key {
            // SAFETY: only the admitted old generation is removed; conflicts remain live.
            unsafe {
                heap::raw::Source::remove(&mut self.retries, position as usize);
            }
        }
    }

    pub(super) fn retry_at(&self) -> Option<clock::Deadline<'d>> {
        // SAFETY: the joint owner retains the initialized retry prefix.
        Some(unsafe { self.retries.heap_first() }?.1)
    }
}
