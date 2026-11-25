use dope_core::driver::schedule::clock;
use o3::{
    depot,
    depot::{arena::slab::key, heap::keyed, queue::round::set},
};

use crate::service::{
    health,
    pool::members::{Idle, Member, Occupied, Ready, Target, Unlinked, Update},
};

type Heap<'d> = keyed::Min<key::Handle<Member>, clock::Deadline<'d>, u32>;

pub(super) struct Queue<'d> {
    retries: Heap<'d>,
}

impl<'d> Queue<'d> {
    pub(super) const fn new(retries: Heap<'d>) -> Self {
        Self { retries }
    }

    pub(super) fn first(
        &mut self,
    ) -> Option<
        keyed::Occupied<'_, key::Handle<Member>, clock::Deadline<'d>, u32>,
    > {
        self.retries.first_entry()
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
        let (retry, mut member) = keyed::Vacant::from_live(unsafe {
            depot::raw::Proof::new(((&mut self.retries, member), key))
        });
        retry.insert(deadline);
        member.get_mut().health.idle = Idle::Backoff;
        Update::Applied
    }

    pub(super) fn release_retry<I, A>(&mut self, member: &mut Unlinked<'_, I, A>) -> Idle {
        let idle = member.get().health.idle;
        if let Idle::Backoff = idle {
            let key = member.key();
            // SAFETY: Backoff is published only after this member's retry is inserted.
            // The exclusive resident and heap borrows prevent retirement or reuse.
            let (retry, member) = keyed::Occupied::from_live(unsafe {
                depot::raw::Proof::new(((&mut self.retries, member), key))
            });
            retry.remove();
            member.get_mut().health.idle = Idle::Exhausted;
        }
        idle
    }

    pub(super) fn reorder<I, A>(entry: Occupied<'_, I, A>) {
        if let set::State::Ready(entry) = entry.state() {
            entry.requeue();
        }
    }

    pub(super) fn remove<'a, I, A>(
        &mut self,
        entry: Occupied<'a, I, A>,
    ) -> Unlinked<'a, I, A> {
        match entry.state() {
            set::State::Ready(entry) => entry.remove(),
            set::State::Idle(mut entry) => {
                self.release_retry(&mut entry);
                entry
            }
        }
    }

    /// A reserved replacement consumes the old retry before changing its generation.
    pub(super) fn retire(&mut self, key: key::Handle<Member>) {
        unsafe { depot::raw::Proof::new(((&mut self.retries, ()), key)) }.retire();
    }

    pub(super) fn retry_at(&self) -> Option<clock::Deadline<'d>> {
        self.retries.peek().map(|entry| *entry.1)
    }
}
