use crate::network::{
    self, Shared,
    conn::{
        event,
        pool::{Key, Keyspace, PARTITIONS, Rearms, recv},
        setup::Native,
    },
    wire::{
        self,
        receive::{
            Chunk,
            mode::{Direct, Disabled, Enabled, Flag, Parking},
        },
    },
};
use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        self, life,
        receive::credit,
        result::SubmitError,
        retained::flight,
        route::{self, Identity, SLOT_MASK, indices::SlotIndex, table::conn},
        schedule::maint,
        settings,
    },
};
use dope_net::Resource;
pub use loan::Loan;
use o3::{
    base::{cell::region, num::Epoch},
    buffer::storage::provided,
    depot::{
        arena::slab::{entries::Exclusive, external, sibling},
        queue::pool,
    },
    mem::{self, slot},
};
pub(in crate::network::conn::pool::recv) use seal::Seal;
use std::{num::NonZero, ops::Deref};

mod loan;
pub mod queue;
mod seal;
pub(super) mod sealed;
pub mod tail;

type Stash<'w, 'd, W, P> = Chunk<'w, 'd, W, provided::raw::Paid<P>, Disabled>;

type Access<'a, T, ID> = external::Grant<'a, T, Epoch, ID, PARTITIONS>;
type Occupied<'a, T, ID> = external::Occupied<'a, T, Epoch, ID, Exclusive<true>, PARTITIONS>;
type Vacant<'a, T, ID> = external::Vacant<'a, T, Epoch, ID, Exclusive<true>, PARTITIONS>;
type Columns<'d, ID, S, P, R> = (Rearms, (Shared<'d, ID>, (S, <P as Mode>::Storage<'d, R>)));
type Selected<'a, 'd, T, ID, S, P, R> = (tail::Slot<'a, T, ID, S>, recv::Borrow<'a, 'd, ID, P, R>);
type Live<'a, 'w, 'd, ID, W, A, N, S, P, R> =
    Selected<'a, 'd, network::Row<'w, 'd, ID, W, A, N>, ID, S, P, R>;

impl<'a, 'w: 'a, 'd: 'w, ID, W, A, N, S, P, R: 'a>
    Row<'a, 'd, network::Row<'w, 'd, ID, W, A, N>, ID, S, P, R>
where
    ID: Identity + 'w,
    W: wire::Spec + 'd,
    S: tail::Store,
    P: Mode,
{
    pub(crate) fn at(
        table: &'a mut tail::Table<'d, network::Row<'w, 'd, ID, W, A, N>, ID, S, P, R>,
        index: SlotIndex,
    ) -> Option<Live<'a, 'w, 'd, ID, W, A, N, S, P, R>> {
        let (entry, columns) = table.rows.occupied_at(index.index().get()).ok()?;
        Some(Self::new(entry, columns).select())
    }

    pub(crate) fn select(self) -> Live<'a, 'w, 'd, ID, W, A, N, S, P, R> {
        let ((_, (_, fields)), _) = self.entry.get();
        let key = fields.key;
        self.with_key(key.target())
    }
}

type Events<'d, R> = pool::Lanes<event::Completion<'d, R>>;

fn parking<'d, R>(
    conns: conn::Capacity,
    bufs: settings::Buffers,
) -> Result<Events<'d, R>, dope_net::Resource> {
    let conns = conns.entries().get();
    let events = usize::from(bufs.into_nonzero().get()) + conns;
    let plan = pool::Plan::new(events, conns)
        .map_err(dope_net::ConfigError::ReceiveLayout)
        .map_err(dope_net::Resource::Config)?;
    pool::Lanes::try_new(plan).map_err(dope_net::Resource::Allocation)
}

const _: () = assert!(
    (SLOT_MASK as usize)
        .checked_add(u16::MAX as usize)
        .is_some()
);

type Flushed<'a, 'w, 'd, ID, W, S, T, P, C, N> = Result<
    (),
    (
        Selected<'a, 'd, network::Row<'w, 'd, ID, W, S, N>, ID, T, P, C>,
        SubmitError,
    ),
>;

pub trait Mode: Flag + Sized {
    type Storage<'d, R>: sibling::Column;
    type Bound<'a, 'd: 'a, R: 'a>: queue::Ops<'a, 'd, R>;

    fn binding<'a, 'storage: 'a, 'd: 'storage, ID: Identity, R: 'storage>(
        storage: &'a Self::Bound<'storage, 'd, R>,
    ) -> Self::Binding<'a, 'd, ID>;

    fn credits<'a, 'd, R>(
        _: &'a Self::Storage<'d, R>,
    ) -> Option<&'a mem::Lease<credit::Storage<'d>>> {
        None
    }

    fn credit<'s, 'a, 'd: 'a, R: 'a>(
        _: &'s Self::Bound<'a, 'd, R>,
    ) -> Option<credit::Slot<'s, 'd>> {
        None
    }

    fn try_storage<'d, R>(
        cap: conn::Capacity,
        bufs: settings::Buffers,
        driver: driver::Reference<'d>,
    ) -> Result<Self::Storage<'d, R>, Resource>;

    fn bind<'a, 'd: 'a, ID: Identity, R: 'a>(
        rearm: recv::Rearm<'a, 'd, ID>,
        slot: sibling::Row<'a, Self::Storage<'d, R>>,
    ) -> recv::Borrow<'a, 'd, ID, Self, R>;
}

impl Mode for Disabled {
    type Storage<'d, R> = ();
    type Bound<'a, 'd: 'a, R: 'a> = &'a mut ();

    fn binding<'a, 'storage: 'a, 'd: 'storage, ID: Identity, R: 'storage>(
        _: &'a Self::Bound<'storage, 'd, R>,
    ) -> Self::Binding<'a, 'd, ID> {
        Direct::NEW
    }

    fn try_storage<'d, R>(
        _: conn::Capacity,
        _: settings::Buffers,
        _: driver::Reference<'d>,
    ) -> Result<(), Resource> {
        Ok(())
    }

    fn bind<'a, 'd: 'a, ID: Identity, R: 'a>(
        rearm: recv::Rearm<'a, 'd, ID>,
        slot: sibling::Row<'a, ()>,
    ) -> recv::Borrow<'a, 'd, ID, Self, R> {
        recv::Borrow {
            rearm,
            storage: slot.unit(),
        }
    }
}

impl Mode for Parking {
    type Storage<'d, R> = Events<'d, R>;
    type Bound<'a, 'd: 'a, R: 'a> = pool::Lane<'a, event::Completion<'d, R>>;

    fn binding<'a, 'storage: 'a, 'd: 'storage, ID: Identity, R: 'storage>(
        _: &'a Self::Bound<'storage, 'd, R>,
    ) -> Self::Binding<'a, 'd, ID> {
        Direct::NEW
    }

    fn try_storage<'d, R>(
        cap: conn::Capacity,
        bufs: settings::Buffers,
        _: driver::Reference<'d>,
    ) -> Result<Events<'d, R>, Resource> {
        parking(cap, bufs)
    }

    fn bind<'a, 'd: 'a, ID: Identity, R: 'a>(
        rearm: recv::Rearm<'a, 'd, ID>,
        slot: sibling::Row<'a, Self::Storage<'d, R>>,
    ) -> recv::Borrow<'a, 'd, ID, Self, R> {
        recv::Borrow {
            rearm,
            storage: slot.lane(),
        }
    }
}

impl Mode for Enabled {
    type Storage<'d, R> = (Events<'d, R>, mem::Lease<credit::Storage<'d>>);
    type Bound<'a, 'd: 'a, R: 'a> = Loan<'a, 'd, R>;

    fn binding<'a, 'storage: 'a, 'd: 'storage, ID: Identity, R: 'storage>(
        storage: &'a Self::Bound<'storage, 'd, R>,
    ) -> Self::Binding<'a, 'd, ID> {
        storage.credit
    }

    fn credits<'a, 'd, R>(
        storage: &'a Self::Storage<'d, R>,
    ) -> Option<&'a mem::Lease<credit::Storage<'d>>> {
        Some(&storage.1)
    }

    fn credit<'s, 'a, 'd: 'a, R: 'a>(
        storage: &'s Self::Bound<'a, 'd, R>,
    ) -> Option<credit::Slot<'s, 'd>> {
        Some(storage.credit)
    }

    fn try_storage<'d, R>(
        cap: conn::Capacity,
        bufs: settings::Buffers,
        driver: driver::Reference<'d>,
    ) -> Result<Self::Storage<'d, R>, Resource> {
        let credit = driver
            .scheduler()
            .try_storage(cap)
            .map_err(Resource::Credit)?;
        Ok((parking(cap, bufs)?, credit))
    }

    fn bind<'a, 'd: 'a, ID: Identity, R: 'a>(
        rearm: recv::Rearm<'a, 'd, ID>,
        slot: sibling::Row<'a, Self::Storage<'d, R>>,
    ) -> recv::Borrow<'a, 'd, ID, Self, R> {
        let (events, credit) = slot.split();
        recv::Borrow {
            rearm,
            storage: Loan::new(events.lane(), credit::Slot::project(credit.lease())),
        }
    }
}

pub(crate) struct Grant<'a, 'd, T, ID: Identity, S, P: Mode, R>(
    sibling::Grant<'a, Access<'a, T, ID>, Columns<'d, ID, S, P, R>>,
);

pub(crate) struct Row<'a, 'd, T, ID: Identity, S, P: Mode, R> {
    pub(super) entry: Occupied<'a, T, ID>,
    columns: sibling::Row<'a, Columns<'d, ID, S, P, R>>,
}

impl<'a, 'd, T, ID: Identity, S, P: Mode, R> Deref for Row<'a, 'd, T, ID, S, P, R> {
    type Target = Occupied<'a, T, ID>;

    fn deref(&self) -> &Self::Target {
        &self.entry
    }
}

pub(crate) struct Reserved<'a, 'd, T, ID: Identity, S, P: Mode, R> {
    entry: Vacant<'a, T, ID>,
    tail: sibling::Row<'a, S>,
    recv: Deferred<'a, 'd, ID, P, R>,
}

pub(crate) struct Deferred<'a, 'd, ID: Identity, P: Mode, R> {
    rearm: recv::Rearm<'a, 'd, ID>,
    storage: sibling::Row<'a, P::Storage<'d, R>>,
}

impl<'a, 'd: 'a, ID: Identity, P: Mode, R: 'a> Deferred<'a, 'd, ID, P, R> {
    fn split<S>(
        columns: sibling::Row<'a, Columns<'d, ID, S, P, R>>,
        keys: Keyspace<'d, ID>,
        epoch: Epoch,
    ) -> (sibling::Row<'a, S>, Self) {
        let (queue, columns) = columns.split_shared();
        let (tail, storage) = columns.split();
        (
            tail,
            Self {
                rearm: recv::Rearm { queue, keys, epoch },
                storage,
            },
        )
    }

    pub(crate) fn bind(self) -> recv::Borrow<'a, 'd, ID, P, R> {
        P::bind(self.rearm, self.storage)
    }
}

impl<'a, 'd: 'a, T, ID: Identity, S, P: Mode, R: 'a> Grant<'a, 'd, T, ID, S, P, R> {
    pub(crate) fn reserve(self, keys: Keyspace<'d, ID>) -> Reserved<'a, 'd, T, ID, S, P, R> {
        let (entry, columns) = self.0.reserve();
        let (tail, recv) = Deferred::split(columns, keys, entry.key().generation());
        Reserved { entry, tail, recv }
    }
}

type Placed<'p, T> =
    slot::Occupied<'p, T, region::Identity<'p>, slot::Bare, slot::raw::Guard<'p, T>>;
type Published<'a, 'd, T, ID, S, P, R, U> =
    (tail::Slot<'a, T, ID, S>, Deferred<'a, 'd, ID, P, R>, U);

impl<'a, 'd: 'a, T, ID: Identity, S: tail::Store, P: Mode, R: 'a> Reserved<'a, 'd, T, ID, S, P, R> {
    pub(crate) fn key(&self) -> Key<'d, ID> {
        self.recv.rearm.key()
    }

    pub(crate) fn insert(self, value: T) -> &'a mut T {
        self.entry.stage(value).commit().into_mut()
    }

    pub(crate) fn try_place<U, E>(
        self,
        init: impl for<'p> FnOnce(
            slot::Vacant<'p, T, region::Identity<'p>>,
            region::Seed<'p, ((), ())>,
        ) -> Result<(Placed<'p, T>, U), E>,
    ) -> Result<Published<'a, 'd, T, ID, S, P, R, U>, E> {
        let (entry, extra) = self.entry.try_place(init)?;
        Ok((S::select(entry, self.tail), self.recv, extra))
    }
}

impl<'a, 'd: 'a, T, ID: Identity, S: tail::Store, P: Mode, R: 'a> Row<'a, 'd, T, ID, S, P, R> {
    pub(in crate::network::conn::pool) fn new(
        entry: Occupied<'a, T, ID>,
        columns: sibling::Row<'a, Columns<'d, ID, S, P, R>>,
    ) -> Self {
        Self { entry, columns }
    }

    pub(crate) fn get_mut(&mut self) -> &mut T {
        self.entry.get_mut()
    }

    pub(super) fn with_key(
        self,
        target: route::Target<'d, ID>,
    ) -> Selected<'a, 'd, T, ID, S, P, R> {
        let (tail, recv) = Deferred::<ID, P, R>::split(
            self.columns,
            Keyspace::new(target.space()),
            target.epoch(),
        );
        (S::select(self.entry, tail), recv.bind())
    }
}

pub(crate) fn flush<
    'a,
    'w: 'a,
    'd: 'w,
    ID,
    W,
    S: 'a,
    T: tail::Store,
    P: Mode,
    C: 'a,
    N: Native<'d> + 'a,
>(
    table: &'a mut tail::Table<'d, network::Row<'w, 'd, ID, W, S, N>, ID, T, P, C>,
    flights: &flight::raw::Slots<'d, ID>,
    work: maint::Work<'_, 'd>,
    passes: NonZero<usize>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Flushed<'a, 'w, 'd, ID, W, S, T, P, C, N>
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
{
    let mut rows = &mut table.rows;
    for _ in 0..passes.get() {
        let Some(lease) = work.lease() else { break };
        let Some(mut ready) = rows.pop() else { break };
        let () = lease.into_parts().1;
        let (control, _) = ready.get_mut();
        let (_, (_, fields)) = control;
        let retry = match fields.engine.recv.stop_pending(driver) {
            Some(retry) => retry,
            None => {
                let target = fields.key.target();
                match sealed::arm::<_, _, true>(control, target, flights, driver.context()) {
                    Ok(retry) => retry,
                    Err(cause) => {
                        let (entry, columns) = ready.into_row();
                        return Err((Row::new(entry, columns).with_key(target), cause));
                    }
                }
            }
        };
        rows = ready.finish(retry.is_needed());
    }
    Ok(())
}
