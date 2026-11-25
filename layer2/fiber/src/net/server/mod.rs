use std::{ops, pin};

use dope::core::driver::route;
use dope::core::driver::route::{Identity, KeyTag};
use dope::net;
use dope::manifold::network::connection::pool::change;
use dope::manifold::network::connection::pool::recv::input;
use dope::manifold::network::wire;
use dope::manifold::network::wire::{open, terminal};
use dope::manifold::network::wire::receive::Chunk;
use o3::depot::queue::indexed::shared;

use crate::{
    core::{
        driver,
        driver::{schedule, schedule::app},
        io::{self, event::Kind},
    },
    manifold::{
        app::{creation, dispatch, dispatch::event, env, receive, receive::Failure},
        network::{listener, listener::{conn, handler}},
        timing,
    },
    net::port::{active::Activation, table::Table},
    runtime::{executor, random},
    wait,
};

pub mod accept;
mod config;
mod queue;
mod requests;

pub use config::Config;
use queue::Queue;
mod plan;

pub use plan::Plan;

type Inner<'watch, 'scope, 'w, 'd, ID, T, W, F> = listener::Listener<
    'watch,
    'w,
    'd,
    ID,
    Queue<'scope, 'w, 'd, W, F, ID>,
    env::Bundle<T, W, timing::Balanced>,
>;

pub struct ListenerPort<'w, 'd: 'w, W: wire::Spec + 'w, ID: Identity = KeyTag<0>> {
    connections: Table<'d, Chunk<'w, 'd, W>, terminal::Error<'w, W>, conn::Id<'d, ID>>,
    accepts: shared::Fifo<conn::Id<'d, ID>>,
    waiters: wait::Queue<'d>,
}

impl<'w, 'd: 'w, W: wire::Spec + 'w, ID: Identity> ListenerPort<'w, 'd, W, ID> {
    fn progress(&self, watch: &listener::Watch<'d>) -> ops::ControlFlow<()> {
        if self.waiters.len() != wait::Length::ZERO
            && (watch.error().is_some() || !self.accepts.is_empty::<0>())
        {
            return ops::ControlFlow::Break(());
        }
        self.connections.progress()
    }

    fn activate(&self, id: conn::Id<'d, ID>, work: app::Work<'_, 'd>) -> receive::Outcome {
        let slot = match self.accepts.try_entry(id.index().into_usize()) {
            Ok(slot) => slot,
            Err(cause) => return receive::Outcome::Failed(Failure::Accept(cause)),
        };
        if self.waiters.wake_one(work) == wait::WakeStatus::Pending {
            return receive::Outcome::Failed(Failure::Contract);
        }
        if self.connections.defer(id) == Activation::Rejected {
            return receive::Outcome::Failed(Failure::Contract);
        }
        slot.push::<0>(id);
        receive::Outcome::Continue
    }
}

#[pin_project::pin_project(!Unpin)]
pub struct Listener<
    'watch,
    'scope,
    'w,
    'd: 'w,
    ID: Identity,
    T: net::Transport,
    W: input::Execution + 'd,
    F: FnMut(open::Error<'w, W>),
> {
    #[pin]
    inner: Inner<'watch, 'scope, 'w, 'd, ID, T, W, F>,
    port: &'scope ListenerPort<'w, 'd, W, ID>,
}

impl<
    'watch,
    'scope,
    'w,
    'd: 'w,
    ID: Identity,
    T: net::Transport,
    W: input::Execution + 'd,
    F: FnMut(open::Error<'w, W>),
> executor::raw::Finishes<'d, Self> for Listener<'watch, 'scope, 'w, 'd, ID, T, W, F>
where
    Queue<'scope, 'w, 'd, W, F, ID>: handler::Runtime<
        'w,
        'd,
        ID,
        Wire = W,
        Egress = o3::buffer::resident::Shared<'d>,
        EgressTag = (),
        EgressMode = dope::manifold::network::connection::egress::exec::Fallible,
    >,
{
    fn call<'app, 'finish, 'owner, 'epoch>(
        finish: executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self>,
    ) -> executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self> {
        let (mut owner, install, proof) = finish.into_parts();
        let child = executor::raw::Finish::new(owner.as_mut().project().inner, install, proof);
        let child = <Inner<'watch, 'scope, 'w, 'd, ID, T, W, F> as executor::raw::Finishes<
            'd,
            _,
        >>::call(child);
        let (install, proof) = child.into_finish();
        executor::raw::Finish::new(owner, install, proof)
    }
}

impl<
    'watch,
    'scope,
    'w,
    'd: 'w,
    ID: Identity,
    T: net::Transport,
    W: input::Execution + 'd,
    F: FnMut(open::Error<'w, W>),
> event::Turn<'d> for Listener<'watch, 'scope, 'w, 'd, ID, T, W, F>
where
    Inner<'watch, 'scope, 'w, 'd, ID, T, W, F>:
        event::Turn<'d, Access = dispatch::raw::Retained>,
    Queue<'scope, 'w, 'd, W, F, ID>: handler::Runtime<
        'w,
        'd,
        ID,
        Wire = W,
        Egress = o3::buffer::resident::Shared<'d>,
        EgressTag = (),
        EgressMode = dope::manifold::network::connection::egress::exec::Fallible,
    >,
{
    type Access = dispatch::raw::Retained;

    /// Retains successful completions until their waiter wake has application credit.
    fn dispatch<'event>(
        mut owner: pin::Pin<&mut Self>,
        done: executor::raw::Dispatch<'event, 'd, impl route::Selection>,
        turn: schedule::Turn<'_, 'd>,
        driver: dispatch::raw::Context<'_, 'd, Self::Access>,
    ) -> ops::ControlFlow<executor::raw::Occupied<'event, 'd>> {
        let kind = done.as_ref();
        if matches!(kind, Kind::Accept(_) | Kind::Tuning(_))
            && turn.app().remaining() == 0
            && match kind {
                Kind::Accept(done) => {
                    matches!(done.outcome(), io::event::net::accept::Outcome::Accepted(_))
                }
                Kind::Tuning(done) => done.outcome().is_ok(),
                _ => false,
            }
        {
            return ops::ControlFlow::Break(done.into_event());
        }
        event::Turn::dispatch(owner.as_mut().project().inner, done, turn, driver)
    }
}

impl<
    'watch,
    'scope,
    'w,
    'd: 'scope + 'w,
    ID: Identity,
    T: net::Transport,
    W: input::Execution + 'd,
    F: FnMut(open::Error<'w, W>),
> Listener<'watch, 'scope, 'w, 'd, ID, T, W, F>
where
    Queue<'scope, 'w, 'd, W, F, ID>: handler::Runtime<
        'w,
        'd,
        ID,
        Wire = W,
        Egress = o3::buffer::resident::Shared<'d>,
        EgressTag = (),
        EgressMode = dope::manifold::network::connection::egress::exec::Fallible,
    >,
{
    pub fn adopt<R>(
        port: &'scope ListenerPort<'w, 'd, W, ID>,
        config: Config<T, R>,
        failed: F,
        hash: random::HashState<'d>,
        watch: &'watch listener::Watch<'d>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<Self, creation::Error>
    where
        T: net::Listen,
        R: change::Prepare<'w, 'd, ID, W>,
    {
        let prepared = config
            .prepare::<W, ID>(port.connections.capacity())
            .prepare(hash, driver)?;
        let inner = prepared.build(Queue::<W, F, ID> { port, failed }, watch, driver)?;
        Ok(Self { inner, port })
    }

    pub fn handle<'a>(&self) -> Handle<'a, 'w, 'd, W, ID>
    where
        'watch: 'a,
        'scope: 'a,
    {
        Handle {
            port: self.port,
            watch: self.inner.watch(),
        }
    }
}

pub struct Handle<'scope, 'w, 'd: 'w, W: wire::Spec, ID: Identity = KeyTag<0>> {
    port: &'scope ListenerPort<'w, 'd, W, ID>,
    watch: &'scope listener::Watch<'d>,
}

impl<W: wire::Spec, ID: Identity> Copy for Handle<'_, '_, '_, W, ID> {}

impl<W: wire::Spec, ID: Identity> Clone for Handle<'_, '_, '_, W, ID> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'scope, 'w, 'd: 'w, W: wire::Spec, ID: Identity> Handle<'scope, 'w, 'd, W, ID> {
    pub fn accept(self) -> accept::Accept<'scope, 'w, 'd, W, ID> {
        accept::Accept::new(self)
    }
}

mod raw;
