use crate::{
    kernel, ring,
    socket::{self, option},
    time,
};
use std::{num, os::fd, ptr};

/// an open ring; closing it waits until the kernel holds none of our memory
pub struct Port<K: ring::raw::Kernel> {
    pub(super) queues: ring::raw::Queues,
    kernel: K,
    pub(super) whole: bool,
    heard: Heard,
}

struct Heard {
    all: bool,
    until: u32,
}

impl<K: ring::raw::Kernel> Port<K> {
    pub fn open(plan: &impl ring::raw::Open<K>) -> Result<Self, ring::Refuse> {
        let (kernel, queues) = plan.open()?;
        let mut port = Self {
            queues,
            kernel,
            whole: true,
            heard: Heard {
                all: true,
                until: 0,
            },
        };
        K::check(&mut port)?;
        Ok(port)
    }

    pub fn mono(&self) -> u64 {
        self.kernel.mono()
    }

    pub const fn room(&self) -> u32 {
        self.queues.entries.room()
    }

    pub const fn entries(&mut self) -> ring::raw::Entries<'_> {
        ring::raw::Entries(&mut self.queues)
    }

    pub const fn batch(&mut self, need: u32) -> ring::raw::Batch<'_, K> {
        ring::raw::Batch::new(self, need)
    }

    pub const fn is_told(&self) -> bool {
        self.heard.all && self.behind() == 0
    }

    /// whether every return has been read; never certain on a polled ring
    pub const fn is_empty(&self) -> bool {
        !K::AWAY && self.whole && self.queues.returns.room() == 0
    }

    pub(super) const fn behind(&self) -> u32 {
        let left = self
            .heard
            .until
            .wrapping_sub(self.queues.returns.count().read);
        if left.cast_signed() < 0 { 0 } else { left }
    }

    pub(super) const fn count(&self) -> Option<ring::raw::Count> {
        if self.whole && self.queues.entries.held() == 0 {
            Some(self.queues.returns.count())
        } else {
            None
        }
    }

    pub fn enter(&mut self, until: ring::raw::Until) {
        self.commit(until);
        if !K::AWAY {
            self.flush();
        }
        self.heard = Heard {
            all: self.whole && (!K::AWAY || self.queues.entries.held() == 0),
            until: self.queues.returns.count().made,
        };
    }

    pub fn flush(&mut self) {
        while self.queues.entries.held() != 0 {
            self.commit(ring::raw::Until::Commit);
        }
    }

    pub fn install(
        &mut self,
        slot: num::NonZeroU32,
        file: fd::BorrowedFd<'_>,
    ) -> Result<(), kernel::Error> {
        self.clear()?;
        self.kernel.install(slot.get(), file)
    }

    pub fn socket(
        &mut self,
        slot: num::NonZeroU32,
        domain: socket::Domain,
        options: &option::Values,
    ) -> Result<(), kernel::Error> {
        self.clear()?;
        self.kernel.socket(slot.get(), domain, options)
    }

    fn clear(&mut self) -> Result<(), kernel::Error> {
        if K::AWAY {
            self.flush();
        }
        if self.queues.entries.held() != 0 {
            self.commit(ring::raw::Until::Commit);
        }
        if self.queues.entries.held() != 0 {
            return Err(kernel::Error::EAGAIN);
        }
        Ok(())
    }

    pub fn provide(
        &mut self,
        group: u16,
        count: ring::Depth,
    ) -> Result<ptr::NonNull<ring::raw::Buf>, kernel::Error> {
        self.kernel.provide(group, count)
    }

    pub(super) fn commit(&mut self, until: ring::raw::Until) {
        use crate::kernel::raw::Native;
        let ring::raw::Queues {
            entries, returns, ..
        } = &mut self.queues;
        returns.publish();
        entries.publish();
        match self.kernel.enter(entries.held(), until) {
            Ok(taken) => entries.taken(taken),
            Err(cause) => Native::invalid(format_args!("ring enter {cause}")),
        }
        returns.look();
        self.whole = self.kernel.is_whole();
    }
}

impl<K: ring::raw::Kernel> Drop for Port<K> {
    fn drop(&mut self) {
        while let Some(entry) = self.queues.entries.undo() {
            use crate::ring::raw::LENT;
            self.queues.lent -= u32::from(entry.word & LENT != 0);
        }
        loop {
            use crate::ring::raw::Recall;
            while let Some(head) = self.batch(0).front() {
                let _ = head.take();
            }
            let until = match self.kernel.recall() {
                Recall::Over => return,
                Recall::Rest if self.queues.lent == 0 => return,
                Recall::Taken => ring::raw::Until::Commit,
                Recall::Runs | Recall::Rest => ring::raw::Until::At(soon(self.mono())),
            };
            self.commit(until);
        }
    }
}

/// the next multiple of ten milliseconds
const fn soon(now: u64) -> time::Timespec {
    const SPAN: u64 = 10_000_000;
    time::Timespec::new((now / SPAN + 1) * SPAN)
}
