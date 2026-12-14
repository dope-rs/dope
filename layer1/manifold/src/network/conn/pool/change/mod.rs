use crate::network::{
    Shared,
    conn::{
        Columns,
        egress::{reserve::demand, storage},
        pool::{
            self,
            pending::Queue,
            recv::{
                input,
                storage::{
                    Mode,
                    tail::{self, Store},
                },
            },
        },
        setup,
    },
    wire::{
        self, domain,
        receive::{Policy, reserve::Kind as _},
        send,
    },
};
use crate::{Control, Row, Setup};
use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        self,
        life::{self, finish::Finish},
        retained::flight,
        route::{self, Identity, lease, table::conn},
    },
};
use dope_net::{ConfigError, Resource};
use o3::{
    depot::{
        arena::{
            pool::recycle,
            slab::{external, sibling},
        },
        capacity::Count,
    },
    mem::slot,
};

pub mod close;

pub struct Retired<'p, 'd, N: setup::Native<'d>, Tag: route::Tag>(
    slot::Occupied<'p, N>,
    N::Saved,
    route::Operation<'d, Tag>,
);

impl<'p, 'd, N: setup::Native<'d>, Tag: route::Tag> Retired<'p, 'd, N, Tag> {
    pub(in crate::network::conn) fn into_parts(
        self,
    ) -> (slot::Occupied<'p, N>, N::Saved, route::Operation<'d, Tag>) {
        (self.0, self.1, self.2)
    }
}

/// Initializes one exact wire runtime from its binding kind.
pub trait Prepare<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w>: Sized
where
    'd: 'w,
{
    fn try_runtime(
        self,
        limits: domain::Limits,
    ) -> Result<W::Runtime<'w, 'd, ID>, dope_net::Resource>;
}

impl<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w> Prepare<'w, 'd, ID, W>
    for domain::Local<W::Runtime<'w, 'd, ID>, W>
{
    fn try_runtime(self, _: domain::Limits) -> Result<W::Runtime<'w, 'd, ID>, dope_net::Resource> {
        Ok(self.runtime)
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w, W> Prepare<'w, 'd, ID, W> for W
where
    W: wire::Spec<Runtime<'w, 'd, ID> = W> + 'w,
{
    fn try_runtime(self, _: domain::Limits) -> Result<W::Runtime<'w, 'd, ID>, dope_net::Resource> {
        Ok(self)
    }
}

pub(crate) struct Storage<'d, ID: Identity, B, K: Copy, const IOV: usize, D: demand::Mode, O> {
    capacity: conn::Capacity,
    flights: flight::Need<ID>,
    egress: storage::Prepared<'d, B, K, IOV, D, O>,
    pending: pool::Pending<'d, ID>,
}

impl<'d, ID: Identity, B, K: Copy, const IOV: usize, D: demand::Mode, O>
    Storage<'d, ID, B, K, IOV, D, O>
{
    pub(crate) fn try_new(
        setup: demand::Setup<D>,
        driver: &mut driver::Local<'d>,
        controls: impl Iterator<Item = O>,
    ) -> Result<Self, Resource>
    where
        O: Default,
    {
        let capacity = setup.capacity();
        let flights = flight::Capacity::connections::<2>(capacity)
            .map_err(ConfigError::FlightCapacity)
            .map_err(Resource::Config)?;
        let pending =
            sibling::Pending::try_new(capacity.bounded()).map_err(Resource::Allocation)?;
        let egress =
            storage::Prepared::try_new(setup, driver, controls).map_err(Resource::Egress)?;
        Ok(Self {
            capacity,
            flights: flight::Need::new(flights),
            egress,
            pending,
        })
    }

    pub(crate) fn prepare<'w, W, S, M, R, C, N: setup::Native<'d>, X: sibling::Column>(
        self,
        retain: domain::Retained,
        bytes: domain::Resident,
        end: R,
        driver: &mut driver::Local<'d>,
        extra: X,
    ) -> pool::Admission<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C, N, X>
    where
        'd: 'w,
        ID: 'w,
        W: wire::Spec + 'w + 'd,
        M: input::Mode<W>,
        R: Prepare<'w, 'd, ID, W>,
    {
        let capacity = self.capacity;
        let slab = sibling::Table::new(
            external::Exclusive::try_new(capacity.entries()).map_err(Resource::Allocation)?,
        );
        let tail = pool::Tail::<'w, 'd, ID, W, M>::try_new(capacity)?;
        let receive = driver.receive();
        let runtime = end.try_runtime(domain::Limits {
            connections: capacity,
            retained: retain,
            resident: bytes,
            receive_len: receive.buffer_len(),
        })?;
        let driver = driver.driver_ref();
        let retained = pool::Store::<W, M>::try_storage::<C>(capacity, receive.buffers(), driver)?;
        let rearm = pool::Rearms::try_count(capacity.bounded()).map_err(Resource::Allocation)?;
        let storage::Prepared { columns, flights } = self.egress;
        let slab = slab
            .try_pair((rearm, (self.pending, ((columns, extra), (tail, retained)))))
            .map_err(ConfigError::ReceiveWidth)
            .map_err(Resource::Config)?;
        Ok((
            Prepared {
                driver,
                slab,
                flights,
                runtime,
            },
            self.flights,
        ))
    }
}

type Paired<'w, 'd, ID, W, S, M, B, K, D, O, C, N, X> = pool::Slab<
    Row<'w, 'd, ID, W, S, N>,
    ID,
    (
        pool::Rearms,
        (
            pool::Pending<'d, ID>,
            (
                (Columns<'d, B, K, D, O>, X),
                (
                    pool::Tail<'w, 'd, ID, W, M>,
                    <pool::Store<W, M> as Mode>::Storage<'d, C>,
                ),
            ),
        ),
    ),
>;
type Bound<'w, 'd, ID, W, S, M, B, K, const IOV: usize, D, O, C, N, X> = (
    pool::Connections<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C, N>,
    Shared<'d, ID, X>,
);

pub(crate) struct Prepared<
    'w,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    S,
    M: input::Mode<W>,
    B,
    K: Copy,
    const IOV: usize,
    D: demand::Mode,
    O,
    C,
    N = Setup<'d>,
    X = (),
> {
    driver: driver::Reference<'d>,
    slab: Paired<'w, 'd, ID, W, S, M, B, K, D, O, C, N, X>,
    flights: recycle::Slots<storage::Entry<'d, IOV>>,
    runtime: W::Runtime<'w, 'd, ID>,
}

impl<'w, 'd, ID, W, S, M, B, K, const IOV: usize, D, O, C, N: setup::Native<'d>, X>
    Prepared<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C, N, X>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    K: Copy,
    D: demand::Mode,
{
    pub(crate) fn capacity(&self) -> Count {
        self.slab.capacity()
    }

    pub(crate) fn bind(
        self,
        route: lease::Claim<'d, ID>,
        flights: flight::raw::Slots<'d, ID>,
    ) -> Bound<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C, N, X> {
        let (seed, stock) = route.into_seed().split();
        let (slab, pending, extra) = self.slab.bind(seed);
        let (columns, extra) = extra.split();
        let driver = self.driver;
        (
            pool::Connections {
                keys: pool::Keyspace::new(driver.targets()),
                driver,
                flights,
                slab: tail::Table { rows: slab },
                egress: storage::Storage::bind(driver, columns, self.flights.bind(stock)),
                runtime: self.runtime,
                pending: Queue::new(pending),
            },
            extra,
        )
    }
}

pub(crate) struct Closed<'d, ID: Identity, N: setup::Native<'d>, S> {
    pub(super) receiver: N::Saved,
    pub(super) key: pool::Key<'d, ID>,
    pub(super) storage: S,
}

impl<'d, ID: Identity, N: setup::Native<'d>, S> Closed<'d, ID, N, S> {
    pub(crate) fn settle<'w, W: wire::Spec + 'd>(
        self,
        control: slot::Occupied<'_, Control<'w, 'd, ID, W, N>>,
        pending: &Queue<'d, ID>,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        'd: 'w,
        ID: 'w,
    {
        let (native, rest) = control.split();
        let close = N::retire(Retired(native, self.receiver, self.key.target().dispatch()));
        let (send, fields) = rest.split();
        let send = <W::SendStorage<'w> as send::Store>::release(send);
        drop(fields);
        if let Err(cause) = close {
            driver.close_error(self.key.target(), cause);
        }
        <W::Receive as Policy<W>>::Reserve::release::<ID>(send, runtime);
        drop(self.storage);
        pending.retire(self.key);
        close::release_send::<ID, W>(pending, runtime);
    }
}

pub(crate) fn finish<'a, 'b, 'w, 'd: 'w, ID, W, S, M, C: 'b, N: setup::Native<'d>>(
    entry: slot::Occupied<'a, Row<'w, 'd, ID, W, S, N>>,
    recv: pool::Receive<'b, 'd, ID, W, M, C>,
    pending: &Queue<'d, ID>,
    runtime: &mut W::Runtime<'w, 'd, ID>,
    finish: &mut Finish<'_, 'd, impl Report<Event = crate::Reported>>,
) -> slot::Occupied<'a, S>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    let key = recv.rearm.key();
    let (control, state) = entry.split();
    let (native, rest) = control.split();
    let (send, fields) = rest.split();
    let send = <W::SendStorage<'w> as send::Store>::release(send);
    let close = N::finish(native);
    drop(fields);
    if let Err(cause) = close {
        finish.close_error(key.target(), cause);
    }
    pending.retire(key);
    drop(recv.storage);
    <W::Receive as Policy<W>>::Reserve::release::<ID>(send, runtime);
    state
}
