//! Driver-installed QUIC mux execution without a socket boundary.
//! Packet proto remains under control of the enclosing runtime.

use crate::conn::id;
use crate::runtime::embedded;
use crate::runtime::mux::app::{Driver, drive, has_work};
use crate::runtime::mux::auth;
use crate::runtime::mux::handler;
use crate::runtime::mux::manage;
use crate::runtime::mux::output;
use crate::runtime::mux::router;
use crate::runtime::routing;
use crate::stream;
pub use config::Config;
pub use control::Control;
use dope::core::driver;
use dope::core::driver::route;
use dope::core::driver::route::indices;
use dope::core::driver::schedule;
use dope::core::driver::schedule::app;
use dope::core::driver::schedule::app::step;
use dope::core::driver::schedule::clock;
use dope::core::driver::schedule::ready;
use dope::manifold::app::dispatch;
use dope::runtime::executor;
pub use error::Error;
use o3::buffer::resident;
use o3::mem::quota;
use output::gate::Gate;
use std::{ops, pin};

pub mod client;
mod config;
mod control;
mod error;
pub mod link;
pub mod plan;
mod raw;
pub mod server;

fn try_ready<'d, const ID: u8>(
    driver: driver::Reference<'d>,
) -> Result<ready::Slot<'d, route::KeyTag<ID>>, ready::Capacity> {
    let target = driver
        .targets::<route::KeyTag<ID>>()
        .bind(indices::SlotIndex::ZERO, route::Epoch::INITIAL);
    driver.ready().make_slot(target.dispatch())
}

pub struct Idle;

pub struct Run<A> {
    app: A,
    work: WorkGraph,
}

#[derive(dope::WorkGraph)]
enum Work {
    Application,
    Transport,
}

/// A socket-free, driver-branded mux and its app scheduler.
#[pin_project::pin_project]
pub struct Endpoint<'d, const ID: u8, H, B: stream::Recv = Vec<u8>, S = Idle>
where
    H: handler::Handler<ID, B, resident::Shared<'d>, id::Driver<'d>>,
{
    #[pin]
    mux: router::Router<H, ID, B, auth::Owned<routing::Plain, id::Driver<'d>>>,
    schedule: S,
    ready: ready::Slot<'d, route::KeyTag<ID>>,
    flush: Gate,
    stopping: bool,
}

impl<'d, const ID: u8, H, B, S> executor::raw::Finishes<'d, Self> for Endpoint<'d, ID, H, B, S>
where
    H: handler::Handler<ID, B, resident::Shared<'d>, id::Driver<'d>>,
    B: stream::Recv,
{
    fn call<'app, 'finish, 'owner, 'epoch>(
        finish: executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self>,
    ) -> executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self> {
        let (mut owner, install, proof) = finish.into_parts();
        manage::Shutdown::new(owner.as_mut().project().mux).finish(proof);
        owner.as_mut().project().mux.finalized(None);
        executor::raw::Finish::new(owner, install, proof)
    }
}

impl<'d, const ID: u8, H, B, S> dispatch::raw::Installs<'d, Self> for Endpoint<'d, ID, H, B, S>
where
    H: handler::Handler<ID, B, resident::Shared<'d>, id::Driver<'d>>,
    B: stream::Recv,
{
    fn call<'app, 'owner>(
        install: executor::raw::Install<'app, 'owner, 'd, Self>,
    ) -> executor::raw::Install<'app, 'owner, 'd, Self> {
        let (mut owner, proof) = install.into_parts();
        owner.as_mut().project().mux.opened();
        executor::raw::Install::new(owner, proof)
    }
}

impl<'d, const ID: u8, H, B, S> Endpoint<'d, ID, H, B, S>
where
    H: handler::Handler<ID, B, resident::Shared<'d>, id::Driver<'d>>,
    B: stream::Recv,
{
    fn new(
        mux: router::Router<H, ID, B, auth::Owned<routing::Plain, id::Driver<'d>>>,
        schedule: S,
        ready: ready::Slot<'d, route::KeyTag<ID>>,
    ) -> Self {
        Self {
            mux,
            schedule,
            ready,
            flush: Gate::new(),
            stopping: false,
        }
    }

    pub fn handler(&self) -> &H {
        self.mux.handler()
    }

    pub fn len(&self) -> usize {
        self.mux.active_conns()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn sole(&self) -> Option<id::Handle<id::Driver<'d>, ID>> {
        self.mux.sole()
    }

    fn progress(
        self: pin::Pin<&Self>,
        clock: clock::Clock<'_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ops::ControlFlow<()>
    where
        S: Drives<'d, ID, H, B>,
    {
        let this = self.project_ref();
        if *this.stopping {
            return if this.mux.is_done() {
                ops::ControlFlow::Continue(())
            } else {
                ops::ControlFlow::Break(())
            };
        }
        let output = this.flush.is_open() && this.mux.has_output();
        let now = clock.now();
        let native = this.mux.schedule(now.into_raw());
        let app = S::has_work(self);
        if output || native.is_break() || app {
            return ops::ControlFlow::Break(());
        }
        if let Some(waits) = state
            && let ops::ControlFlow::Continue(Some(at)) = native
        {
            waits.until(now.deadline_at(at));
        }
        ops::ControlFlow::Continue(())
    }

    fn shutdown_at<'turn>(
        self: pin::Pin<&mut Self>,
        work: app::Work<'turn, 'd>,
        now: clock::Moment<'d>,
    ) {
        let raw = now.into_raw();
        let mut this = self.project();
        if !*this.stopping {
            *this.stopping = true;
            manage::Shutdown::new(this.mux.as_mut()).begin();
        }
        while !this.mux.as_ref().is_done() {
            let Some(permit) = work.permit() else {
                return;
            };
            manage::Shutdown::new(this.mux.as_mut()).step(permit, raw);
        }
    }
}

trait Drives<'d, const ID: u8, H, B>: Sized
where
    H: handler::Handler<ID, B, resident::Shared<'d>, id::Driver<'d>>,
    B: stream::Recv,
{
    fn drive<'turn>(
        endpoint: pin::Pin<&mut embedded::Endpoint<'d, ID, H, B, Self>>,
        work: app::Work<'turn, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    );

    fn has_work(_: pin::Pin<&embedded::Endpoint<'d, ID, H, B, Self>>) -> bool {
        false
    }
}

impl<'d, const ID: u8, H, B> Drives<'d, ID, H, B> for embedded::Idle
where
    H: handler::Handler<ID, B, resident::Shared<'d>, id::Driver<'d>>,
    B: stream::Recv,
{
    fn drive<'turn>(
        endpoint: pin::Pin<&mut embedded::Endpoint<'d, ID, H, B>>,
        work: app::Work<'turn, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        let now = driver.driver_ref().clock().now();
        let raw = now.into_raw();
        let mut mux = endpoint.project().mux;
        while mux.as_ref().schedule(raw).is_break() {
            let Some(permit) = work.permit() else {
                return;
            };
            mux.as_mut().drive_net(permit, now);
        }
    }
}

impl<'d, const ID: u8, H, B, A> Drives<'d, ID, H, B> for embedded::Run<A>
where
    H: handler::Handler<ID, B, resident::Shared<'d>, id::Driver<'d>>,
    B: stream::Recv,
    A: Driver<'d, H, ID, B, resident::Shared<'d>>,
{
    fn drive<'turn>(
        endpoint: pin::Pin<&mut embedded::Endpoint<'d, ID, H, B, Self>>,
        work: app::Work<'turn, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        let now = driver.driver_ref().clock().now();
        let raw = now.into_raw();
        let mut this = endpoint.project();
        let mut mux = this.mux.as_mut();
        let schedule = this.schedule;
        loop {
            let app = has_work(mux.as_ref(), &schedule.app);
            let net = mux.as_ref().schedule(raw).is_break();
            let admit = schedule.work.admit(|source| match source {
                Work::Application => {
                    use crate::runtime::mux::app::BATCH_QUANTUM;

                    if !app {
                        return quota::Admission::Empty;
                    }
                    let parent = this.ready.target();
                    let quantum = usize::from(BATCH_QUANTUM.get());
                    let mut driven = 0usize;
                    while driven < quantum {
                        let outcome =
                            drive(mux.as_mut(), &mut schedule.app, parent, work, driver, raw);
                        let batch = match outcome {
                            quota::Admission::Empty => {
                                return if driven == 0 {
                                    quota::Admission::Empty
                                } else {
                                    quota::Admission::Item(())
                                };
                            }
                            quota::Admission::Exhausted => {
                                return if driven == 0 {
                                    quota::Admission::Exhausted
                                } else {
                                    quota::Admission::Item(())
                                };
                            }
                            quota::Admission::Item(step::Flow::Batch) => true,
                            quota::Admission::Item(step::Flow::Yield) => false,
                        };
                        driven += 1;
                        if !batch {
                            break;
                        }
                    }
                    quota::Admission::Item(())
                }
                Work::Transport => {
                    if !net {
                        return quota::Admission::Empty;
                    }
                    let Some(permit) = work.permit() else {
                        return quota::Admission::Exhausted;
                    };
                    mux.as_mut().drive_net(permit, now);
                    quota::Admission::Item(())
                }
            });
            match admit {
                quota::Admission::Item(()) => {}
                quota::Admission::Empty | quota::Admission::Exhausted => break,
            }
        }
    }

    fn has_work(endpoint: pin::Pin<&embedded::Endpoint<'d, ID, H, B, Self>>) -> bool {
        let this = endpoint.project_ref();
        has_work(this.mux, &this.schedule.app)
    }
}
