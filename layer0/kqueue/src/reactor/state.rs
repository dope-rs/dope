use crate::{
    output::{self, pending::Pending, state},
    reactor::{
        input::{
            self, sealed,
            sealed::registry::{Reads, cancel},
        },
        watch::Poll,
    },
    ring::{
        event::Event,
        sealed::slots::{Layout, Slots},
    },
    sockets::Handle,
    store::{buffer::ReceivePool, change::Changes, table::Files},
};
use crate::{
    reactor::{
        ready::{Poll as _, store::Create},
        retry::{self, Occupied as _, State as _},
    },
    table::{
        Files as _,
        change::{self, Changes as _, Delete as _, Interest as _, Write as _},
        registry::{self, Entry as _, Occupied as _},
    },
};
use dope_sys::{
    engine::{register::Interest, ring::config::Build},
    io::{
        reactor::{complete, ready::Fault},
        socket,
    },
    memory::buffer,
    table::change::Filter,
};
use o3::buffer::storage::provided::native;
use o3::depot::{index::set, map::Plan};
use std::mem;
type Watch = Poll<Slots, Fault>;
pub(crate) struct State<T, L> {
    pub(crate) retries: state::State<Pending<Slots>>,
    pub(crate) files: Files<Slots>,
    pub(crate) poll: Watch,
    pub(crate) reads: Reads<Slots>,
    pub(crate) recv: ReceivePool<L>,
    pub(crate) source: Option<(T, Interest)>,
    pub(crate) stopping: bool,
}

impl<T: complete::Token, L: buffer::Receive> State<T, L> {
    pub(crate) fn try_new(config: Build<L>) -> Result<(Self, (native::raw::Address, L)), Create> {
        const {
            let word = mem::size_of::<usize>();
            assert!(
                mem::size_of::<
                    socket::Pending<
                        <Slots as retry::Context>::Extent,
                        <Slots as retry::Context>::Hold,
                    >,
                >() == 2 * word
            );
            assert!(
                mem::size_of::<<Changes<Slots> as change::Changes>::Id>() == mem::size_of::<u64>()
            );
            assert!(mem::size_of::<<Changes<Slots> as change::Changes>::Tail<'_>>() == word);
            assert!(
                mem::size_of::<Files<Slots>>()
                    == mem::size_of::<(
                        Box<[Option<Handle>]>,
                        <Slots as change::Slots>::Capacity,
                        set::State,
                        <Slots as change::Slots>::Capacity,
                        Changes<Slots>,
                    )>()
            );
        }
        let slots = Layout::try_new(config.files, config.range).map_err(Create::Layout)?;
        let plan = Plan::from_bounded(config.files);
        let (recv, context) = ReceivePool::try_new(config.receive).map_err(Create::Allocation)?;
        let reads = Reads::try_new(plan).map_err(Create::Allocation)?;
        let retries = state::State::try_new(plan).map_err(Create::Allocation)?;
        let files = Files::try_new(slots).map_err(Create::Allocation)?;
        let poll = Poll::try_new().map_err(Create::Reactor)?;
        Ok((
            Self {
                retries,
                files,
                poll,
                reads,
                recv,
                source: None,
                stopping: false,
            },
            context,
        ))
    }

    pub(crate) fn has_changes(&self) -> bool {
        !self.files.changes().is_empty()
    }

    pub(crate) fn stage_delete(&mut self) -> Result<(), Fault> {
        self.poll.check()?;
        let reads = self.reads.files().map(|id| (id, Filter::Read));
        let writes = self.retries.files().map(|id| (id, Filter::Write));
        self.files.try_delete(reads.chain(writes))?.commit();
        Ok(())
    }

    pub(crate) fn terminal(&mut self) -> Option<Event<T>> {
        if !self.stopping {
            return None;
        }
        let event = cancel(&mut self.reads).or_else(|| self.retries.cancel());
        if event.is_none() {
            self.stopping = false;
        }
        event
    }

    pub(crate) fn cancel(&mut self, key: usize) -> Result<bool, Fault> {
        if let Some(owner) = self.reads.by_token(key) {
            if let Some(interest) = self.files.read(owner.get().file())? {
                interest.delete();
            }
            owner.remove();
            return Ok(true);
        }
        if let Some(owner) = self.retries.occupied(key) {
            let id = <Pending<Slots> as retry::Entry>::file(owner.record());
            if let Some(interest) = self.files.write(id)? {
                interest.cancel();
            }
            owner.remove();
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) fn read(&mut self) -> input::Arm<'_, Slots, Event<T>, Watch> {
        input::Arm::new(&mut self.files, &mut self.reads, &mut self.poll)
    }

    pub(crate) fn write(&mut self) -> output::Retry<'_, Slots, Event<T>, Watch> {
        output::Retry::new(&mut self.files, &mut self.retries, &mut self.poll)
    }

    pub(crate) fn poll(
        &mut self,
        query: registry::Query<sealed::Slot<Slots>>,
    ) -> Option<sealed::Poll<'_, T, L>> {
        let arm = input::Arm::new(&mut self.files, &mut self.reads, &mut self.poll);
        sealed::Poll::new(arm, &mut self.recv, query)
    }
}
