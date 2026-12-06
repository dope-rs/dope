use dope::core::dope_sys::io::reactor::event::Report;
use std::{cell::Cell, convert::Infallible, ops::ControlFlow, pin};

use dope::core::{
    driver::{
        life, schedule,
        settings::{self, Routes},
    },
    executor::{
        self,
        session::{self, PROPAGATE},
    },
};
use dope_fiber::{
    reply,
    reply::{
        Work, layout,
        layout::{Capacity, Data, Entries, Lanes, Layout, Limit},
        recv::{Accepted, attach},
        usage,
        usage::{Bytes, Usage},
    },
};
use dope_test::harness::scenario;
use o3::{alloc, base::cell::region, mem::rc};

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
    pub fn try_arena<'d>(
        layout: Layout,
        proof: region::Identity<'d>,
    ) -> Result<reply::raw::Arena<'d, Self, Usage>, alloc::Error> {
        reply::raw::Storage::try_new(layout, proof)?.try_arena()
    }

    pub fn try_receiver<'s, 'd>(
        lane: reply::raw::Lane<'s, 'd, Self, Usage>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Result<reply::raw::Receiver<&'s reply::raw::Arena<'d, Self, Usage>>, attach::Error> {
        reply::raw::Receiver::try_new(lane, token, [Accepted::Payload], ())
    }

    pub const fn data(drops: &'a Drops) -> Self {
        Self {
            failure: None,
            bytes: 0,
            drops,
        }
    }

    pub const fn mixed(drops: &'a Drops) -> Self {
        Self {
            failure: None,
            bytes: 1,
            drops,
        }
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
    arena: &'scope reply::raw::Arena<'region, D, D::Amount, Counted<'a>>,
    drops: &'a Drops,
    pub(crate) released: Vec<reply::raw::Released>,
    pub(crate) max_drops: usize,
}

impl<'scope, 'region, 'a, D: usage::Footprint> Maintenance<'scope, 'region, 'a, D> {
    pub const fn new(
        arena: &'scope reply::raw::Arena<'region, D, D::Amount, Counted<'a>>,
        drops: &'a Drops,
    ) -> Self {
        Self {
            arena,
            drops,
            released: Vec::new(),
            max_drops: 0,
        }
    }

    pub fn try_drain(
        &mut self,
        session: &mut life::Core<'_, 'region, (), impl Report<Event = crate::common::Reported>>,
    ) -> Result<(), session::Error<()>> {
        PROPAGATE.run_for(session, self, scenario::TIMEOUT, |_| ())
    }
}

impl<'region, D: usage::Footprint> executor::raw::Layout<'region>
    for &mut Maintenance<'_, 'region, '_, D>
{
    type Scope = Infallible;
    type ParkPlan = ();
}

// SAFETY: the pinned root exclusively borrows this observer, has no routes or
// pinned fields, and consumes the supplied turn only in its own park call.
unsafe impl<'region, D: usage::Footprint> executor::raw::App<'region>
    for &mut Maintenance<'_, 'region, '_, D>
{
    const ROUTES: settings::Routes = Routes::EMPTY;
    const COORDS: usize = 0;
    const PARK: bool = true;

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        _: executor::raw::Progress<'_, '_, 'region>,
        _: Option<&mut schedule::Waits<'region>>,
    ) -> ControlFlow<()> {
        match app.arena.work() {
            Work::Pending => ControlFlow::Break(()),
            Work::Idle => ControlFlow::Continue(()),
        }
    }

    /// # Safety
    /// The root and turn belong to this installed owner.
    unsafe fn park<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'region>,
        driver: &'driver mut life::Lifecycle<'region, impl Report<Event = crate::common::Reported>>,
    ) where
        'region: 'driver + 'turn,
    {
        let this = app.get_mut();
        let before = this.drops.count();
        if let Some(released) = this
            .arena
            .maintain(turn.app(), driver.context().region_token())
        {
            this.released.push(released);
        }
        this.max_drops = this
            .max_drops
            .max(this.drops.count().saturating_sub(before));
    }
}
