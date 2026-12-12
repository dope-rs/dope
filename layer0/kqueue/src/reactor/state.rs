use crate::{
    output::{self, pending::Pending, state},
    reactor::{
        Closed, Queue, Slot, Slots,
        entry::event::Event,
        input::{
            self, sealed,
            sealed::registry::{Reads, cancel},
        },
        watch::Poll,
    },
    store::{
        buffer::{Buffer, ReceivePool},
        table::Files,
    },
};
use o3::depot::index::set;
use std::{mem, ops};

use dope_sys::{
    Errno,
    io::{
        reactor::{
            complete::{self, Queue as _},
            ready::{self, Poll as _, delivery::entry, store::Layout},
            retry::State as _,
        },
        socket::option,
    },
    table::{
        Files as _,
        change::{self, Changes as _, Delete as _},
        closed, registry,
    },
};

use crate::{Backend, sockets::Handle, store::change::Changes};

type Watch<C> = Poll<Slots<C>, <C as Layout>::PollFailure>;
type Read<'a, C> = sealed::Poll<
    'a,
    <C as entry::Context>::Reader,
    <C as Layout>::Receive,
    Event<C, Buffer>,
    Watch<C>,
>;

pub struct State<C: Layout> {
    pub(super) retries: state::State<Pending<C::Writer>>,
    pub(super) files: Files<Slots<C>>,
    pub(super) poll: Watch<C>,
    pub(super) reads: Reads<C::Reader>,
    pub(super) recv: ReceivePool<C::Receive>,
}

impl<C: Layout> State<C> {
    pub(crate) const LAYOUT: () = {
        let word = mem::size_of::<usize>();
        assert!(mem::size_of::<Queue<C>>() == 3 * word);
        assert!(mem::size_of::<<Queue<C> as complete::Queue>::Vacancy<'_>>() == word);
        assert!(mem::size_of::<Event<C, Buffer>>() == 3 * word);
        assert!(mem::size_of::<complete::Dequeued<Event<C, Buffer>>>() == 4 * word);
        assert!(mem::size_of::<Option<complete::Dequeued<Event<C, Buffer>>>>() == 4 * word);
        assert!(
            mem::size_of::<State<C>>()
                == mem::size_of::<(
                    state::State<Pending<C::Writer>>,
                    Files<Slots<C>>,
                    Watch<C>,
                    Reads<C::Reader>,
                    ReceivePool<C::Receive>,
                )>()
        );
        assert!(mem::size_of::<output::Data<C::Writer>>() == 2 * word);
        assert!(
            mem::size_of::<<Changes<Slots<C>> as change::Changes>::Id>() == mem::size_of::<u64>()
        );
        assert!(mem::size_of::<<Changes<Slots<C>> as change::Changes>::Tail<'_>>() == word);
        assert!(
            mem::size_of::<Files<Slots<C>>>()
                == mem::size_of::<(
                    Box<[Option<Handle>]>,
                    <Slots<C> as change::raw::Slots>::Capacity,
                    set::State,
                    <Slots<C> as change::raw::Slots>::Capacity,
                    Changes<Slots<C>>,
                )>()
        );
    };

    pub(super) fn has_changes(&self) -> bool {
        !self.files.changes().is_empty()
    }

    pub(super) fn can_resume(&self) -> bool {
        self.reads.can_resume(self.recv.has_free())
    }

    pub(super) fn quiesce<const RESUME: bool>(
        &mut self,
    ) -> Result<(), ready::Failures<C::PollFailure>> {
        self.poll.check()?;
        if let ops::ControlFlow::Break(()) = self.poll.execute(
            || {
                let reads = self.reads.files().map(|id| (id, change::Filter::Read));
                let writes = self.retries.files().map(|id| (id, change::Filter::Write));
                self.files.try_delete(reads.chain(writes))?.commit();
                Ok::<(), change::Index<_>>(())
            },
            C::PollFailure::from,
        ) {
            return self.poll.check().map_err(ready::Failures::from);
        }
        self.poll.revoke(&mut self.files)?;
        if RESUME {
            self.reads.clear();
            self.retries.clear();
        }
        Ok(())
    }

    pub(super) fn cancel(&mut self) -> Option<Event<C, Buffer>> {
        cancel(&mut self.reads).or_else(|| self.retries.cancel())
    }

    pub(super) fn close(&mut self, slot: Slot<C>, pending: &mut Queue<C>) -> Closed<C> {
        if let Some(raw) = self.files.raw(slot) {
            if let ops::ControlFlow::Continue(Some(target)) = self.poll.execute(
                || self.reads.remove_fd(raw, &mut self.files),
                C::PollFailure::from,
            ) {
                pending.suppress(target);
            }
            if !self.poll.is_failed()
                && let ops::ControlFlow::Continue(Some(target)) = self.write().take_fd(raw)
            {
                pending.suppress(target);
            }
        }
        let file = self.files.close(slot);
        closed::Completed {
            slot,
            file,
            reactor: self.poll.check(),
        }
    }

    pub(crate) fn set<O: option::Cursor>(
        &self,
        slot: super::Slot<C>,
        options: Option<O>,
    ) -> Result<(), Errno> {
        let Some(fd) = self.files.borrow(slot) else {
            return Err(Errno::BAD_DESCRIPTOR);
        };
        options.map_or(Ok(()), |opts| opts.apply::<Backend>(fd))
    }

    pub(crate) fn read(&mut self) -> input::Arm<'_, C::Reader, Event<C, Buffer>, Watch<C>> {
        input::Arm::new(&mut self.files, &mut self.reads, &mut self.poll)
    }

    pub(crate) fn write(
        &mut self,
    ) -> output::raw::Retry<'_, C::Writer, Event<C, Buffer>, Watch<C>> {
        output::raw::Retry::new(&mut self.files, &mut self.retries, &mut self.poll)
    }

    pub(super) fn poll(
        &mut self,
        query: registry::Query<sealed::Slot<C::Reader>>,
    ) -> Option<Read<'_, C>> {
        let arm = input::Arm::new(&mut self.files, &mut self.reads, &mut self.poll);
        sealed::Poll::new(arm, &mut self.recv, query)
    }
}
