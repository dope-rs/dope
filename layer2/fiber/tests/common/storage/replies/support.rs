use dope::core::dope_sys::io::reactor::event::Report;
use std::{cell::Cell, convert::Infallible, num::NonZero, ops::ControlFlow, pin};

use dope::core::{
    driver::{life, schedule, schedule::state},
    executor::{
        self,
        session::{self, PROPAGATE},
    },
};
use dope_fiber::reply::{
    Work,
    layout::{self, Capacity, Data, Entries, Lanes, Layout, Limit},
    recv::{Accepted, attach},
    store::{Arena, Lane, Receiver},
    usage::{self, Bytes, Usage},
};
use dope_test::harness::scenario;
use o3::{
    alloc,
    base::cell::{brand, region},
    depot::queue::{
        links,
        pool::{self, fair, fair::credit::Peers},
    },
    mem::rc,
};

type Gate<'d, const N: u8 = 0> = region::Token<region::Identity<'d, N>>;
type Store<'d, 'a, D, const ONE: bool = false, P = ((), ())> =
    Arena<'d, D, <D as usage::Footprint>::Amount, Counted<'a>, (), ONE, 1, P>;

pub struct Setup<'d>(
    pub Gate<'d>,
    pub Gate<'d, 1>,
    pub region::Seed<'d, ((), ())>,
);

#[derive(Debug)]
pub enum Build {
    Layout(layout::Error),
    Storage(alloc::Error),
    Queue(fair::Error),
    Lanes(NonZero<u32>),
}

type Paired<'d, K> = (
    Gate<'d>,
    Gate<'d, 1>,
    Arena<'d, (), Usage, (), K>,
    Peers<'d, ((), ()), ()>,
);

impl<'d> Setup<'d> {
    pub fn blocked(resource: usage::Resource, required: usize) -> usage::Backpressure {
        use o3::mem::credit::fair::{Axis, Cause};
        let usage::Capacity::Unavailable(cause) = usage::Capacity::from(Cause::Exhausted {
            axis: Axis::<3>::ALL[resource as usize],
            required,
            available: 0,
        }) else {
            unreachable!("credit")
        };
        cause
    }

    pub fn new(seed: region::Seed<'d>) -> Self {
        let (root, seed) = seed.split();
        let (_, (token, issue)) = brand::Identity::claim(root);
        Self(token, issue, seed)
    }

    pub fn try_pair<K>(seed: region::Seed<'d>, layout: Layout) -> Result<Paired<'d, K>, Build> {
        let Self(token, issue, seed) = Self::new(seed);
        let lanes = layout.lane_count().get() as usize;
        let arena = Arena::try_new(layout, &issue, seed).map_err(Build::Storage)?;
        let plan = pool::Plan::fair(lanes, lanes).map_err(Build::Queue)?;
        let queues = fair::Lanes::try_new(plan, &token).map_err(Build::Storage)?;
        let queues = arena.requests(queues).map_err(Build::Lanes)?;
        Ok((token, issue, arena, queues))
    }

    pub fn try_arena<'a, D: usage::Footprint>(
        issue: &Gate<'d, 1>,
        seed: region::Seed<'d, ((), ())>,
        [lanes, entries]: [usize; 2],
        sizes: [[usize; 3]; 2],
    ) -> Result<Store<'d, 'a, D>, Build> {
        let layout = layout(lanes, entries, sizes).map_err(Build::Layout)?;
        Arena::try_new(layout, issue, seed).map_err(Build::Storage)
    }
}

pub(crate) fn limit(data: usize, bytes: usize, values: usize) -> layout::Limit {
    Limit::new(Data::new(data), Bytes::new(bytes), values)
}

pub(crate) fn capacity(
    lanes: usize,
    entries: usize,
    data: usize,
    bytes: usize,
    values: usize,
) -> layout::Capacity {
    Capacity::new(
        Lanes::new(lanes),
        Entries::new(entries),
        Data::new(data),
        Bytes::new(bytes),
        values,
    )
}

pub(crate) fn layout(
    lanes: usize,
    entries: usize,
    [pool, max]: [[usize; 3]; 2],
) -> Result<Layout, layout::Error> {
    let [data, bytes, values] = pool;
    let [items, size, count] = max;
    Layout::new(
        capacity(lanes, entries, data, bytes, values),
        limit(items, size, count),
    )
}

#[derive(Default)]
pub struct Drops(pub(crate) Cell<usize>);

pub struct Counted<'a> {
    pub(crate) failure: Option<u8>,
    pub(crate) bytes: usize,
    pub(crate) drops: &'a Drops,
}

pub struct Cause<'a> {
    pub(crate) value: u8,
    pub(crate) drops: &'a Drops,
}

impl Drops {
    pub const fn new() -> Self {
        Self(Cell::new(0))
    }

    pub fn count(&self) -> usize {
        self.0.get()
    }

    pub fn record(&self) {
        self.0.set(self.0.get() + 1);
    }
}

impl<'a> Counted<'a> {
    pub fn try_receiver<'s, 'd, D: usage::Footprint>(
        lane: Lane<'s, 'd, D, D::Amount, Self>,
        token: &mut Gate<'d>,
        issue: &mut Gate<'d, 1>,
    ) -> Result<Receiver<&'s Store<'d, 'a, D>>, attach::Error> {
        lane.try_register(token, issue, [Accepted::Payload], ((), None))
    }

    pub const fn payload(drops: &'a Drops, bytes: usize) -> Self {
        Self {
            failure: None,
            bytes,
            drops,
        }
    }

    pub const fn data(drops: &'a Drops) -> Self {
        Self::payload(drops, 0)
    }

    pub const fn mixed(drops: &'a Drops) -> Self {
        Self::payload(drops, 1)
    }

    pub const fn is_data(&self) -> bool {
        self.failure.is_none()
    }
}

impl<'a> Cause<'a> {
    pub const fn new(value: u8, drops: &'a Drops) -> Self {
        Self { value, drops }
    }
}

impl usage::Footprint for Counted<'_> {
    type Amount = usage::Usage;

    fn footprint(&self) -> usage::Usage {
        Usage::new(Bytes::new(self.bytes), usize::from(self.failure.is_none()))
    }
}

impl<'a> From<&Cause<'a>> for Counted<'a> {
    fn from(cause: &Cause<'a>) -> Self {
        Self {
            failure: Some(cause.value),
            bytes: 0,
            drops: cause.drops,
        }
    }
}

impl Drop for Counted<'_> {
    fn drop(&mut self) {
        self.drops.record();
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum Error {
    Retain(rc::Error),
    Failed(Option<u8>),
}

impl From<rc::Error> for Error {
    fn from(cause: rc::Error) -> Self {
        Self::Retain(cause)
    }
}

impl From<Counted<'_>> for Error {
    fn from(value: Counted<'_>) -> Self {
        Self::Failed(value.failure)
    }
}

pub struct Maintenance<'scope, 'region, 'a, D: usage::Footprint = Counted<'a>> {
    arena: &'scope Store<'region, 'a, D>,
    released: Vec<links::raw::Key<'region, ((), ())>>,
}

impl<'scope, 'region, 'a, D: usage::Footprint> Maintenance<'scope, 'region, 'a, D> {
    pub fn step<const ONE: bool, P>(
        control: &mut state::Core<'region>,
        token: &mut Gate<'region>,
        arena: &Store<'region, 'a, D, ONE, P>,
    ) -> Option<usize> {
        let turn = control.begin();
        let work = turn.turn().app();
        let _share = work.share::<{ schedule::LIMIT }>();
        arena.maintain(work, token).map(|lane| lane.index().get())
    }

    pub fn reclaim<const ONE: bool, P>(
        control: &mut state::Core<'region>,
        token: &mut Gate<'region>,
        arena: &Store<'region, 'a, D, ONE, P>,
    ) {
        for _ in 0..3 {
            if arena.inflight().get() == 0 {
                break;
            }
            Self::step(control, token, arena);
        }
        assert_eq!(arena.inflight().get(), 0);
        assert!(matches!(arena.work(), Work::Idle));
    }

    pub const fn new(arena: &'scope Store<'region, 'a, D>) -> Self {
        Self {
            arena,
            released: Vec::new(),
        }
    }

    pub fn try_drain(
        &mut self,
        session: &mut life::Core<'_, 'region, (), impl Report<Event = crate::common::Reported>>,
    ) -> Result<(), session::Error<()>> {
        let drain = Drain(session.driver().state_token().bind(self));
        PROPAGATE.run(session, drain, scenario::TIMEOUT, |_| ())
    }

    pub fn try_check<const N: usize>(
        &mut self,
        session: &mut life::Core<'_, 'region, (), impl Report<Event = crate::common::Reported>>,
        expected: [usize; N],
    ) -> Result<(), session::Error<()>> {
        self.try_drain(session)?;
        assert!(
            self.released
                .drain(..)
                .map(|key| key.index().get())
                .eq(expected)
        );
        Ok(())
    }
}

struct Drain<'s, 'scope, 'region, 'a, D: usage::Footprint>(
    region::Value<region::Identity<'region, 1>, &'s mut Maintenance<'scope, 'region, 'a, D>>,
);

impl<'region, D: usage::Footprint> executor::Observer<'region> for Drain<'_, '_, 'region, '_, D> {
    type Scope = Infallible;
    const PARK: bool = true;

    fn waiting<const STOP: bool>(
        app: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'region>,
        _: Option<&mut schedule::Waits<'region>>,
    ) -> ControlFlow<()> {
        match view.regions().1.borrow(&app.0).arena.work() {
            Work::Pending => ControlFlow::Break(()),
            Work::Idle => ControlFlow::Continue(()),
        }
    }

    fn parked<'i>(
        app: pin::Pin<&Self>,
        turn: schedule::Turn<'_, 'region>,
        driver: &mut life::Lifecycle<'region, impl Report<Event = crate::common::Reported>>,
        _: session::Permit<'i, 'region>,
    ) where
        Self: 'i,
    {
        let (token, state) = driver.context().regions_mut();
        let this = state.borrow_mut(&app.0);
        if let Some(released) = this.arena.maintain(turn.app(), token) {
            this.released.push(released);
        }
    }
}
