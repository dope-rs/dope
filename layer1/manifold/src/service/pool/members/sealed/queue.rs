use dope_core::driver::schedule::clock;
use o3::{
    alloc,
    depot::{self, arena::slab::key, capacity, heap, queue::round::set},
};

use crate::service::{
    health,
    pool::members::{
        Exhausted, Member, Occupied, Phase, Ready, Record, Records, Target, Unlinked, Update,
    },
};

type Heap<'d> = alloc::raw::Block<
    heap::raw::Capacity<(key::Handle<Member>, clock::Deadline<'d>), u32, (), capacity::Count, true>,
    u32,
>;

pub(in crate::service::pool) struct Queue<'d> {
    retries: Heap<'d>,
}

impl<'d> Queue<'d> {
    pub(in crate::service::pool::members) fn try_new(
        limit: capacity::Count,
    ) -> Result<Self, heap::Error> {
        Ok(Self {
            retries: heap::raw::Capacity::try_new(limit)?.allocate()?,
        })
    }

    pub(in crate::service::pool::members) fn try_promote<I, A>(
        &mut self,
        records: &mut Records<I, A>,
        now: clock::Moment<'d>,
    ) -> Result<(), Exhausted> {
        if self.retry_at().is_none_or(|at| at > now) {
            return Ok(());
        }
        // SAFETY: the observed minimum belongs to this initialized heap prefix.
        let key = unsafe { heap::raw::Source::remove(&mut self.retries, 0) }.0;
        // SAFETY: this retry retained an occupied, unlinked member in the corresponding set.
        // The exclusive loans cover removal and promotion without any application call.
        let (entry, ()) =
            Unlinked::from_live(unsafe { depot::raw::Proof::new(((records, ()), key)) });
        Record::try_resume(entry, Ready::Probe)?;
        Ok(())
    }

    pub(in crate::service::pool::members) fn fail<I, A>(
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
            set::State::Ready(entry) if entry.get().health.phase == Phase::Dial(Ready::Healthy) => {
                entry.remove()
            }
            set::State::Idle(entry) if entry.get().health.phase == Phase::Dial(Ready::Probe) => {
                entry
            }
            _ => return Update::Ignored,
        };
        let deadline = backoff.retry_at(&mut member.get_mut().health.failures, now);
        let key = member.key();
        // SAFETY: this healthy or probing member has no retry. Its absence leaves
        // one slot in the heap allocated for exactly the same domain.
        unsafe {
            heap::raw::Source::append(&mut self.retries, (key, deadline));
        }
        member.get_mut().health.phase = Phase::Backoff;
        Update::Applied
    }

    pub(in crate::service::pool::members) fn release<I, A, P>(
        &mut self,
        member: &mut set::Occupied<'_, Record<I, A>, Member, P>,
    ) -> Phase {
        let phase = member.get().health.phase;
        if let Phase::Backoff = phase {
            let key = member.key();
            // SAFETY: Backoff is published only after this member's retry is inserted.
            // The exclusive resident and heap borrows prevent retirement or reuse.
            let position = unsafe { self.retries.position(key) };
            // SAFETY: the same Backoff proof retains this exact live reverse position.
            unsafe {
                heap::raw::Source::remove(&mut self.retries, position as usize);
            }
            member.get_mut().health.phase = Phase::Exhausted;
        }
        phase
    }

    pub(in crate::service::pool::members) fn remove<'a, I, A>(
        &mut self,
        entry: Occupied<'a, I, A>,
    ) -> Unlinked<'a, I, A> {
        match entry.state() {
            set::State::Ready(entry) => entry.remove(),
            set::State::Idle(mut entry) => {
                self.release(&mut entry);
                entry
            }
        }
    }

    pub(in crate::service::pool::members) fn retry_at(&self) -> Option<clock::Deadline<'d>> {
        // SAFETY: the joint owner retains the initialized retry prefix.
        Some(unsafe { self.retries.heap_first() }?.1)
    }
}
