use std::pin;

pub use config::Config;
use config::Seed;
pub use crate::client::conn::engine::Service as Engine;
use dope_core::driver::{
    route::Identity,
    schedule::{self, maint},
};
use dope_net::tcp;
use crate::network::wire;
use dope_runtime::{client, topology::lending};
pub use pool::Pool;
use session::policy;
use work::{Task, Work, WorkGraph};

use crate::{
    app::{dispatch, env},
    client::{
        app::Wake,
        conn::Id,
        session,
        side,
    },
    service::{discover, sync},
    timing,
};

mod config;
mod pool;
pub mod topology;
mod work;

/// Discovery-driven connection owner for one logical service.
#[pin_project::pin_project]
pub struct Connector<
    'w,
    'd: 'w,
    ID: Identity,
    const MAX_CONNECTIONS: usize,
    N,
    D,
    R,
    I,
    O,
    E = env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>,
    const ENDPOINTS: usize = 16,
> where
    N: session::Parser<'d, ID>,
    E: env::Spec,
    E::Transport: dope_net::Transport,
    I: Eq,
    R: sync::Policy,
    D: discover::Driver<'d>,
{
    #[pin]
    engine: Engine<'w, 'd, ID, N, R, I, E, ENDPOINTS, D::Feedback, side::Disabled>,
    discovery: D,
    observer: O,
    work: WorkGraph,
}

impl<
    'w,
    'd: 'w,
    ID: Identity,
    const MAX: usize,
    N,
    R,
    I,
    E,
    const ENDPOINTS: usize,
    D,
    O,
> dispatch::raw::Projection<'d>
    for Connector<'w, 'd, ID, MAX, N, D, R, I, O, E, ENDPOINTS>
where
    N: session::Target<'d, ID, MAX> + policy::Compatible<'w, 'd, E::Wire, ID>,
    E: env::Spec,
    E::Wire: 'd,
    E::Transport: dope_net::Transport,
    I: Eq,
    R: sync::Policy,
    D: discover::Driver<'d>,
{
    type Inner = Engine<'w, 'd, ID, N, R, I, E, ENDPOINTS, D::Feedback, side::Disabled>;

    fn inner(self: pin::Pin<&Self>) -> pin::Pin<&Self::Inner> {
        self.project_ref().engine
    }

    fn inner_mut(self: pin::Pin<&mut Self>) -> pin::Pin<&mut Self::Inner> {
        self.project().engine
    }
}

impl<
    'w,
    'd: 'w,
    ID: Identity,
    const MAX_CONNECTIONS: usize,
    N,
    D,
    R,
    I,
    O,
    E,
    const ENDPOINTS: usize,
> lending::Root<'d>
    for Connector<'w, 'd, ID, MAX_CONNECTIONS, N, D, R, I, O, E, ENDPOINTS>
where
    N: session::Parser<'d, ID> + client::Provider<'d> + Unpin,
    E: env::Spec,
    E::Transport: dope_net::Transport,
    I: Eq,
    R: sync::Policy,
    D: discover::Driver<'d>,
{
    type Provider = N;

    fn provider(self: pin::Pin<&Self>) -> pin::Pin<&Self::Provider> {
        lending::Root::provider(self.project_ref().engine)
    }
}

impl<
    'w,
    'd: 'w,
    ID: Identity,
    const MAX_CONNECTIONS: usize,
    N,
    R,
    I,
    E,
    const ENDPOINTS: usize,
    D,
    O,
> Connector<'w, 'd, ID, MAX_CONNECTIONS, N, D, R, I, O, E, ENDPOINTS>
where
    N: session::Parser<'d, ID>,
    E: env::Spec,
    E::Transport: dope_net::Transport,
    I: Eq,
    R: sync::Policy,
    D: discover::Driver<'d>,
{
    pub fn session(&self) -> &N {
        self.engine.session()
    }

    pub fn session_mut(self: pin::Pin<&mut Self>) -> &mut N {
        self.project().engine.session_mut()
    }

    pub fn conn_mut(self: pin::Pin<&mut Self>, conn: Id<'d, ID>) -> Option<&mut N::ConnState> {
        self.project().engine.conn_mut(conn)
    }

    /// Wakes one exact connector generation.
    pub fn wake(self: pin::Pin<&mut Self>, conn: Id<'d, ID>) -> Wake {
        self.project().engine.wake(conn)
    }

    fn next(
        self: pin::Pin<&mut Self>,
        work: maint::Work<'_, 'd>,
        due: bool,
    ) -> Option<Task> {
        let reserved = work.lease()?;
        let this = self.project();
        let mut candidates = *this.work;
        let mut engine = this.engine;
        for _ in 0..WorkGraph::SLOTS {
            let task = match candidates.take() {
                Work::Discovery => {
                    if due { Some(Task::Discovery) } else { None }
                }
                Work::Retirement => match engine.as_mut().control_mut().next_retirement() {
                    Some(lane) => Some(Task::Retirement(lane)),
                    None => None,
                },
            };
            if let Some(task) = task {
                let _ = reserved.into_parts();
                *this.work = candidates;
                return Some(task);
            }
        }
        None
    }
}

impl<'w, 'd: 'w, ID: Identity, N, R, I, E, const ENDPOINTS: usize>
    Engine<'w, 'd, ID, N, R, I, E, ENDPOINTS, discover::Notify, side::Disabled>
where
    N: session::Parser<'d, ID>,
    E: env::Spec,
    E::Transport: dope_net::Transport,
    I: Eq,
    R: sync::Policy,
{
    pub fn discover<const MAX: usize, D: discover::Output + discover::RefreshAt<'d>, O>(
        self,
        lookup: D,
        watch: O,
        at: schedule::clock::Moment<'d>,
    ) -> Connector<'w, 'd, ID, MAX, N, discover::Refreshing<'d, D>, R, I, O, E, ENDPOINTS>
    where
        N: session::Target<'d, ID, MAX>,
    {
        Connector {
            engine: self,
            discovery: discover::Refreshing::new(lookup, at),
            observer: watch,
            work: WorkGraph::new(),
        }
    }
}

mod cycle;

mod raw;
