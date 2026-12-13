use std::{array, cell::Cell, convert::Infallible, mem, task::Poll};

use crate::common::native::Report;
use engine::core::{
    control,
    driver::{
        life,
        schedule::{self, ready},
    },
    executor::{
        self,
        drive::clock,
        root::{self, Runner as _},
        session::{self, OBSERVE},
    },
};

pub mod native;
pub mod tree;

use tree::Tree;

type Snapshot<const N: usize> = Result<Vec<[usize; N]>, Exhausted>;

pub const SPARSE_WINDOWS: [usize; 16] = [1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0];
pub const COORD_WINDOWS: [usize; 4] = [schedule::LIMIT; 4];
pub const COORD_TARGET: usize = schedule::LIMIT + 1;

pub struct Samples<const N: usize> {
    active: Cell<bool>,
    counts: [Cell<usize>; N],
}

impl<const N: usize> Default for Samples<N> {
    fn default() -> Self {
        Self {
            active: Cell::new(false),
            counts: [const { Cell::new(0) }; N],
        }
    }
}

impl<const N: usize> Samples<N> {
    pub fn record(&self, index: usize) -> Record<'_> {
        Record {
            active: &self.active,
            count: &self.counts[index],
        }
    }

    pub fn child<const MORE: bool>(&self, index: usize) -> Child<'_, MORE> {
        Child {
            record: self.record(index),
        }
    }

    pub fn tree(&self, start: usize) -> Tree<'_> {
        Tree::new((start..N).map(|i| self.record(i)))
    }

    pub fn head(&self) -> Head<'_, Tree<'_>, false> {
        Head {
            tree: self.tree(0),
            record: self.record(128),
        }
    }

    pub fn try_run<'env: 'd, 'd>(
        &self,
        session: &mut life::Core<'env, 'd, (), Report>,
        app: impl executor::raw::App<'d>,
        source: impl clock::Input<'d> + clock::Origin<'d>,
        windows: &[usize],
    ) -> Result<Snapshot<N>, session::Error<Infallible>> {
        let rounds = Rounds {
            windows,
            stats: self,
            samples: Vec::with_capacity(windows.len()),
        };
        let (turns, shutdown) =
            OBSERVE.run(session, app, source, |app| app.run_turns(source, rounds))?;
        assert!(shutdown.is_none(), "shutdown {shutdown:?}, turns {turns:?}");
        turns.map_err(session::Error::Drive)
    }
}

struct Rounds<'a, const N: usize> {
    windows: &'a [usize],
    stats: &'a Samples<N>,
    samples: Vec<[usize; N]>,
}

#[derive(Debug)]
pub struct Exhausted;

impl<'d, const N: usize> root::Root<'d> for Rounds<'_, N> {
    type Output = Snapshot<N>;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (root, wake, work, _) = context.into_parts();
        let this = root.get_mut();
        let active = &this.stats.active;
        if active.get() {
            this.samples
                .push(array::from_fn(|i| this.stats.counts[i].get()));
        }
        let Some((&left, windows)) = this.windows.split_first() else {
            active.set(false);
            return Poll::Ready(Ok(mem::take(&mut this.samples)));
        };
        this.windows = windows;
        active.set(true);
        while work.remaining() > left {
            let Some(_permit) = work.permit() else {
                active.set(false);
                return Poll::Ready(Err(Exhausted));
            };
        }
        wake.wake();
        Poll::Pending
    }
}

#[derive(Clone, Copy)]
pub struct Record<'d> {
    active: &'d Cell<bool>,
    count: &'d Cell<usize>,
}

impl Record<'_> {
    fn visit(&self, more: bool) -> control::Flow {
        if !self.active.get() {
            return control::Flow::Idle;
        }
        self.count.update(|n| n + 1);
        if more {
            control::Flow::More
        } else {
            control::Flow::Idle
        }
    }
}

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
#[coordinate]
pub struct Child<'d, const MORE: bool> {
    #[dispatcher(state)]
    pub record: Record<'d>,
}

impl<const MORE: bool> Child<'_, MORE> {
    fn coordinate(this: child_coord::Fields<'_, '_, MORE>) -> control::Flow {
        this.record.visit(MORE)
    }
}

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
#[coordinate]
pub struct Head<'d, T, const MORE: bool> {
    #[pin]
    #[app]
    pub tree: T,
    #[dispatcher(state)]
    pub record: Record<'d>,
}

impl<T, const MORE: bool> Head<'_, T, MORE> {
    fn coordinate(this: head_coord::Fields<'_, '_, T, MORE>) -> control::Flow {
        this.record.visit(MORE)
    }
}

#[derive(Default)]
pub struct Deferred<'d> {
    calls: Cell<usize>,
    wake: Cell<Option<ready::Target<'d>>>,
}

impl<'d> root::Root<'d> for &Deferred<'d> {
    type Output = usize;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (root, wake, _, _) = context.into_parts();
        let observed = root.get_mut();
        let calls = observed.calls.get();
        if calls == COORD_TARGET {
            observed.wake.set(None);
            return Poll::Ready(calls);
        }
        observed.wake.set(Some(wake));
        Poll::Pending
    }
}

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine, driver = 'd)]
#[coordinate]
pub struct Limited<'a, 'd: 'a> {
    #[pin]
    #[app]
    pub child: Child<'d, true>,
    #[dispatcher(state)]
    pub observed: &'a Deferred<'d>,
}

impl<'a, 'd> Limited<'a, 'd> {
    fn coordinate(this: limited_coord::Fields<'_, 'a, 'd>) -> control::Flow {
        let Some(wake) = this.observed.wake.get() else {
            return control::Flow::Idle;
        };
        let calls = this.observed.calls.get();
        if calls == COORD_TARGET {
            return control::Flow::Idle;
        }
        let calls = calls + 1;
        this.observed.calls.set(calls);
        if calls == COORD_TARGET {
            wake.wake();
            control::Flow::Idle
        } else {
            control::Flow::More
        }
    }
}
