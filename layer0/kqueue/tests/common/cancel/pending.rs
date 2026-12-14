use std::num::{NonZero, NonZeroUsize};

use dope_kqueue::store::done;
use dope_kqueue::{
    reactor::read,
    table::{self, change},
};
use dope_sys::{
    io::reactor,
    table::{Install, registry::Failure},
};
use o3::{alloc, depot::map::Plan};

use crate::Entry;
use crate::common::{
    Files, Poll,
    cancel::{Context, Event},
    slots::{
        Slots,
        inputs::{Layout, Missing, Physical},
    },
    socket,
};

use dope_kqueue::{
    reactor::input::sealed::registry::{Key, Kind, Query, Reads},
    store::change::Id,
};

type Queue = done::Queue<Event>;
type Index = <Slots as change::Slots>::Index;

#[derive(Debug)]
pub enum Error {
    Allocation(alloc::Error),
    Socket(socket::Error),
    Install(Install<Index>),
    Interest(table::Error<Index, Missing>),
    Registry {
        id: Key,
        file: Id<Physical>,
        cause: Failure,
    },
    Poll(reactor::Create),
}

pub struct Pending {
    pub files: Files,
    pub reads: Reads<Context>,
    pub poll: Poll,
    pub queue: Queue,
    pub peer: socket::Peer,
}

pub(crate) fn insert(
    reads: &mut Reads<Context>,
    entry: Entry,
) -> Result<NonZeroUsize, (Entry, Failure)> {
    Ok(reads.try_vacant(entry)?.insert())
}

pub(crate) fn received(reads: &mut Reads<Context>, key: NonZeroUsize) -> Option<Id<Physical>> {
    let owner = reads.occupied(Query::Echo(key))?;
    let slot = owner.get();
    (slot.family() == read::Family::Recv).then_some(slot.file())
}

impl Pending {
    pub fn try_new() -> Result<Self, Error> {
        let mut files = Files::try_new(Layout).map_err(Error::Allocation)?;
        let mut reads = Reads::<Context>::try_new(Plan::fixed::<2>()).map_err(Error::Allocation)?;
        let (socket, peer) = socket::try_pair().map_err(Error::Socket)?;
        files
            .install(Physical::at::<1>(), socket)
            .map_err(Error::Install)?;
        let (_, interest) = files
            .output::<{ libc::EVFILT_READ }>(Physical::at::<1>())
            .map_err(Error::Interest)?;
        let entry = Entry::new(interest.id(), NonZeroUsize::MIN, Kind::Recv);
        let key = insert(&mut reads, entry).map_err(|(entry, cause)| Error::Registry {
            id: entry.id(),
            file: entry.file(),
            cause,
        })?;
        interest.arm(libc::EV_ADD | libc::EV_DISPATCH, key);
        Ok(Self {
            files,
            reads,
            peer,
            poll: Poll::try_new().map_err(Error::Poll)?,
            queue: Queue::try_new(NonZero::<u32>::MIN).map_err(Error::Allocation)?,
        })
    }

    pub fn is_pending(&mut self) -> bool {
        received(&mut self.reads, NonZeroUsize::MIN).is_some()
            && self.files.borrow(Physical::at::<1>()).is_some()
            && self.queue.entries().is_empty()
    }
}
