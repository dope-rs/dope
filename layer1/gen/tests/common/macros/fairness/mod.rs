use engine::core::dope_sys::io::reactor::event::Report;
use std::{
    array,
    cell::Cell,
    convert::Infallible,
    marker::{PhantomData, PhantomPinned},
    mem,
    pin::Pin,
    rc::Rc,
    task::Poll,
};

use engine::core::{
    control,
    driver::{
        life,
        route::{Identity, KeyTag},
        schedule::{self, ready},
        settings,
    },
    executor::{self, root},
};

pub mod native;
pub mod tree;

pub const SPARSE_WINDOWS: [usize; 16] = [1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0];
pub const COORD_WINDOWS: [usize; 4] = [schedule::LIMIT; 4];
pub const COORD_TARGET: usize = schedule::LIMIT + 1;
pub const IDLE_WINDOW: [usize; 1] = [schedule::LIMIT];

pub struct Rounds<'a, const N: usize> {
    windows: &'a [usize],
    active: &'a Cell<bool>,
    counts: &'a [Rc<Cell<usize>>; N],
    samples: Vec<[usize; N]>,
}

impl<'a, const N: usize> Rounds<'a, N> {
    pub fn new(
        windows: &'a [usize],
        active: &'a Cell<bool>,
        counts: &'a [Rc<Cell<usize>>; N],
    ) -> Self {
        Self {
            windows,
            active,
            counts,
            samples: Vec::with_capacity(windows.len()),
        }
    }
}

#[derive(Debug)]
pub struct Exhausted;

impl<'d, const N: usize> root::Root<'d> for Rounds<'_, N> {
    type Output = Result<Vec<[usize; N]>, Exhausted>;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (root, wake, work, _) = context.into_parts();
        let this = root.get_mut();
        if this.active.get() {
            this.samples
                .push(array::from_fn(|index| this.counts[index].get()));
        }
        let Some((&left, windows)) = this.windows.split_first() else {
            this.active.set(false);
            return Poll::Ready(Ok(mem::take(&mut this.samples)));
        };
        this.windows = windows;
        this.active.set(true);
        while work.remaining() > left {
            let Some(_permit) = work.permit() else {
                this.active.set(false);
                return Poll::Ready(Err(Exhausted));
            };
        }
        wake.wake();
        Poll::Pending
    }
}

pub struct Eager<ID: Identity> {
    active: Rc<Cell<bool>>,
    count: Rc<Cell<usize>>,
    marker: PhantomData<fn() -> ID>,
    _pinned: PhantomPinned,
}

impl<ID: Identity> Eager<ID> {
    pub fn new(active: &Rc<Cell<bool>>, count: &Rc<Cell<usize>>) -> Self {
        Self {
            active: Rc::clone(active),
            count: Rc::clone(count),
            marker: PhantomData,
            _pinned: PhantomPinned,
        }
    }
}

impl<'d, ID: Identity> executor::raw::Layout<'d> for Eager<ID> {
    type Scope = Infallible;
    type ParkPlan = ();
}

// SAFETY: Eager has no native pointer and stays pinned throughout installation.
unsafe impl<'d, ID: Identity> executor::raw::App<'d> for Eager<ID> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
    const PARK: bool = true;

    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        let this = app.as_ref().get_ref();
        if this.active.get() {
            while turn.app().permit().is_some() {
                this.count.set(this.count.get() + 1);
            }
        }
    }
}

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
pub struct Pair<A: Identity, B: Identity> {
    #[pin]
    #[app]
    pub first: Eager<A>,
    #[pin]
    #[app]
    pub second: Eager<B>,
}

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
pub struct Nested {
    #[pin]
    #[app]
    pub first: Pair<KeyTag<0>, KeyTag<1>>,
    #[pin]
    #[app]
    pub second: Pair<KeyTag<2>, KeyTag<3>>,
}

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
#[coordinate]
pub struct Child {
    #[dispatcher(state)]
    pub active: Rc<Cell<bool>>,
    #[dispatcher(state)]
    pub count: Rc<Cell<usize>>,
}

impl Child {
    fn coordinate(this: child_coord::Fields<'_, '_>) -> control::Flow {
        if !this.active.get() {
            return control::Flow::Idle;
        }
        this.count.set(this.count.get() + 1);
        control::Flow::More
    }
}

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
#[coordinate]
pub struct Parent {
    #[pin]
    #[app]
    pub child: Child,
    #[dispatcher(state)]
    pub active: Rc<Cell<bool>>,
    #[dispatcher(state)]
    pub count: Rc<Cell<usize>>,
}

impl Parent {
    fn coordinate(this: parent_coord::Fields<'_, '_>) -> control::Flow {
        if !this.active.get() {
            return control::Flow::Idle;
        }
        this.count.set(this.count.get() + 1);
        control::Flow::More
    }
}

#[derive(Default)]
pub struct Deferred<'d> {
    pub calls: Cell<usize>,
    wake: Cell<Option<ready::Target<'d>>>,
}

pub struct AwaitWork<'d> {
    pub observed: Rc<Deferred<'d>>,
}

impl<'d> root::Root<'d> for AwaitWork<'d> {
    type Output = usize;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (root, wake, _, _) = context.into_parts();
        let observed = &root.get_mut().observed;
        if observed.calls.get() == COORD_TARGET {
            observed.wake.set(None);
            return Poll::Ready(observed.calls.get());
        }
        observed.wake.set(Some(wake));
        Poll::Pending
    }
}

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine, driver = 'd)]
#[coordinate]
pub struct Limited<'d> {
    #[pin]
    #[app]
    pub child: Child,
    #[dispatcher(state)]
    pub observed: Rc<Deferred<'d>>,
}

impl<'d> Limited<'d> {
    fn coordinate(this: limited_coord::Fields<'_, 'd>) -> control::Flow {
        let Some(wake) = this.observed.wake.get() else {
            return control::Flow::Idle;
        };
        if this.observed.calls.get() == COORD_TARGET {
            return control::Flow::Idle;
        }
        let calls = this.observed.calls.get() + 1;
        this.observed.calls.set(calls);
        if calls == COORD_TARGET {
            wake.wake();
            control::Flow::Idle
        } else {
            control::Flow::More
        }
    }
}
