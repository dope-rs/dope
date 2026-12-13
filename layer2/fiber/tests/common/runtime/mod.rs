use std::{cell::Cell, convert::Infallible, pin::Pin, ptr};

use dope_core::{
    client,
    dope_sys::io::reactor::event::Report,
    driver::{
        life::{self, finish::Finish},
        schedule::{self, ready::Target},
    },
    executor,
    topology::lending,
};
use dope_fiber::task::{context::Context, wait::Queue, wait::Waiter};

use crate::common::Reported;

pub mod profile;

pub struct Parent<'a, 'd> {
    pub queue: &'a Queue<'d>,
    pub target: Target<'d>,
    pub step: &'a Cell<u8>,
}

#[pin_project::pin_project(PinnedDrop)]
pub struct Tail<'app, 'a, 'd> {
    queue: client::Bound<'app, 'd, Parent<'a, 'd>, &'a Queue<'d>>,
    target: Target<'d>,
    step: &'a Cell<u8>,
    installed: Cell<[usize; 2]>,
    #[pin]
    waiter: Waiter<'a, 'd>,
}

impl<'a, 'd> client::Provider<'d> for Parent<'a, 'd> {
    type Client<'app>
        = Tail<'app, 'a, 'd>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: client::Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (parent, scope) = context.into_parts();
        Tail {
            queue: scope.bind(parent.queue),
            target: parent.target,
            step: parent.step,
            installed: Cell::new([0; 2]),
            waiter: Waiter::new(),
        }
    }
}

impl<'d> lending::Resume<'d> for Parent<'_, 'd> {}

impl<'d> executor::Observer<'d> for Parent<'_, 'd> {
    type Scope = Infallible;

    fn ended(app: executor::Stage<'_, 'd, Self, false>) {
        let app = app.inspect();
        assert_eq!(app.step.replace(3), 2);
        assert_eq!(app.queue.len().get(), 0);
    }

    fn finished(app: Pin<&mut Self>, finish: &mut Finish<'_, 'd, impl Report<Event = Reported>>) {
        assert!(finish.is_forced());
        assert_eq!(app.step.replace(4), 3);
    }
}

impl Drop for Parent<'_, '_> {
    fn drop(&mut self) {
        assert_eq!(self.step.replace(5), 4);
    }
}

impl Tail<'_, '_, '_> {
    fn addresses(&self) -> [usize; 2] {
        [
            ptr::from_ref(self).addr(),
            ptr::from_ref(&self.waiter).addr(),
        ]
    }
}

impl<'d> executor::Observer<'d> for Tail<'_, '_, 'd> {
    type Scope = Infallible;
    const COORDS: usize = schedule::LIMIT + 1;
    const PARK: bool = true;

    fn installed(app: executor::Stage<'_, 'd, Self, true>) {
        let app = app.inspect();
        app.installed.set(app.addresses());
    }

    fn stopping(
        app: Pin<&Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) {
        let context = Context::new(app.target, turn.app(), driver.context());
        let queue = *app.queue;
        let waiter = app.project_ref().waiter;
        assert!(queue.try_register(waiter, &context).is_ok());
    }

    fn finished(app: Pin<&mut Self>, finish: &mut Finish<'_, 'd, impl Report<Event = Reported>>) {
        assert!(finish.is_forced());
        assert_eq!(app.step.replace(1), 0);
    }
}

#[pin_project::pinned_drop]
impl PinnedDrop for Tail<'_, '_, '_> {
    fn drop(self: Pin<&mut Self>) {
        assert_eq!(self.addresses(), self.installed.get());
        assert_eq!(self.queue.len().get(), 1);
        assert_eq!(self.step.replace(2), 1);
    }
}
