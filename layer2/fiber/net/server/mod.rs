use crate::{
    core::driver::{self, schedule::app},
    manifold::{
        app::{
            creation,
            env::{self, quota},
            receive::{self, Failure},
        },
        network::listener::{self, conn, handler, native, topology},
        timing,
    },
    net::port::{Activation, table::Table},
    wait,
};
use dope::{
    core::{
        driver::route::{Identity, KeyTag},
        executor,
    },
    manifold::network::{
        conn::{egress::exec::Fallible, pool::change},
        wire::{self, open, receive::Chunk, terminal},
    },
    net,
    runtime::random,
};
use o3::{
    base::cell::region,
    buffer::{resident, storage, storage::provided},
    depot::queue::indexed::fifo,
};
use std::ops;
pub mod accept;
mod config;
mod plan;
mod queue;
mod raw;
pub use config::Config;
pub use plan::Plan;
pub(super) use queue::Queue;

type Inner<'watch, 'scope, 'w, 'd, ID, T, W, F> = listener::Listener<
    'watch,
    'w,
    'd,
    topology::Bundle<ID, Queue<'scope, 'w, 'd, W, F, ID>, env::Bundle<T, W, timing::Balanced>>,
>;

pub struct ListenerPort<'w, 'd: 'w, W: wire::Spec + 'w, ID: Identity = KeyTag<0>> {
    connections:
        Table<'d, Chunk<'w, 'd, W, provided::raw::Open>, terminal::Error<'w, W>, conn::Id<'d, ID>>,
    accepts: fifo::raw::Store<conn::Id<'d, ID>, (), 1, ()>,
    waiters: wait::Queue<'d>,
}

impl<'w, 'd, W: wire::Spec + 'w, ID: Identity> ListenerPort<'w, 'd, W, ID> {
    fn progress(&self, watch: &listener::Watch<'d>) -> ops::ControlFlow<()> {
        if self.waiters.len() != wait::Length::ZERO
            && (watch.error().is_some() || !self.accepts.queue::<0>().is_empty())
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

impl<'scope, 'w, 'd, W: wire::Spec, ID: Identity> Handle<'scope, 'w, 'd, W, ID> {
    pub fn accept(self) -> accept::Accept<'scope, 'w, 'd, W, ID> {
        accept::Accept::new(self)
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
    W: wire::Spec + 'd,
    F: FnMut(open::Error<'w, W>),
> where
    (): handler::For<T::Prepared>,
{
    #[pin]
    inner: Inner<'watch, 'scope, 'w, 'd, ID, T, W, F>,
}

impl<
    'watch,
    'scope,
    'w,
    'd: 'scope,
    ID: Identity,
    T: net::Transport,
    W: wire::Spec + 'd,
    F: FnMut(open::Error<'w, W>),
> Listener<'watch, 'scope, 'w, 'd, ID, T, W, F>
where
    (): handler::For<T::Prepared>,
    Queue<'scope, 'w, 'd, W, F, ID>: handler::Application<
            'w,
            'd,
            ID,
            Wire = W,
            Peer = (),
            Native = native::Fixed,
            Egress = storage::Shared<resident::State<'d>>,
            EgressTag = (),
            EgressMode = Fallible,
            Input = receive::Delivery<receive::Retained, false, false>,
        >,
{
    pub fn adopt<R>(
        port: &'scope ListenerPort<'w, 'd, W, ID>,
        config: Config<T, R>,
        failed: F,
        hash: random::HashState<'d>,
        watch: &'watch listener::Watch<'d>,
        driver: &mut driver::Local<'d>,
        (seed, domains): (region::Seed<'d, ID::Path>, &'d mut ()),
    ) -> Result<Self, creation::Error>
    where
        T: net::Listen<Prepared: quota::Family>,
        R: change::Prepare<'w, 'd, ID, W>,
    {
        let prepared = topology::Install::<ID, env::Bundle<T, W, timing::Balanced>, R>::adopt(
            config.bound,
            port.connections.capacity(),
            config.stream,
            config.direct_flights,
            config.egress,
            config.wire,
        )
        .prepare(hash, driver, seed)?;
        let inner = prepared.build(Queue::<W, F, ID> { port, failed }, watch, driver, domains)?;
        Ok(Self { inner })
    }

    pub fn handle<'a>(&self) -> Handle<'a, 'w, 'd, W, ID>
    where
        'watch: 'a,
        'scope: 'a,
    {
        Handle {
            port: self.inner.handler().port,
            watch: self.inner.watch(),
        }
    }
}

impl<
    'watch,
    'scope,
    'w,
    'd,
    ID: Identity,
    T: net::Transport,
    W: wire::Spec + 'd,
    F: FnMut(open::Error<'w, W>),
> executor::raw::Layout<'d> for Listener<'watch, 'scope, 'w, 'd, ID, T, W, F>
where
    (): handler::For<T::Prepared>,
{
    type Scope = <Inner<'watch, 'scope, 'w, 'd, ID, T, W, F> as executor::raw::Layout<'d>>::Scope;
    type ParkPlan = ();
}
