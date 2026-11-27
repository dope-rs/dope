use std::ops;

use dope::core::driver::route::{Identity, KeyTag};
use dope::manifold::network::connection::pool::change;
use dope::manifold::network::connection::pool::recv::input;
use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::Chunk;
use dope::manifold::network::wire::{open, terminal};
use dope::net;
use dope::runtime::random;
use o3::depot::queue::indexed::shared;

use crate::{
    core::{driver, driver::schedule::app},
    manifold::{
        app::{creation, env, receive, receive::Failure},
        network::{
            listener,
            listener::{conn, handler},
        },
        timing,
    },
    net::port::{active::Activation, table::Table},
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
    'd: 'scope + 'w,
    ID: Identity,
    T: net::Transport,
    W: input::Execution + 'd,
    F: FnMut(open::Error<'w, W>),
> Listener<'watch, 'scope, 'w, 'd, ID, T, W, F>
where
    Queue<'scope, 'w, 'd, W, F, ID>: handler::Application<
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
        driver: &mut driver::Local<'d>,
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
