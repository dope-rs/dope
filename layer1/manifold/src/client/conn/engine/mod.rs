use crate::{
    app::{env, receive},
    client::{
        self,
        app::{self, resume},
        attempt, conn, session,
        side::{self, mode::Mode},
    },
    network::{
        conn::{
            egress::{
                metadata::Queue,
                reserve::demand,
                storage::{self, Lease},
            },
            pool::{
                self,
                recv::{self, input, storage::tail},
            },
            setup::Native as _,
        },
        wire::{
            self,
            receive::{Policy, publish, reserve::Kind},
        },
    },
    service::bindings::failures,
};
use dope_core::driver::{route::Identity, schedule::ready};
mod drive;
pub(crate) mod liveness;
mod machine;
pub(crate) mod ops;
mod peers;
pub(crate) mod shutdown;
mod state;
pub(in crate::client) mod transfer;
pub(in crate::client) use drive::Attempts;
pub(crate) use drive::Drive;
pub use machine::Machine;
pub(in crate::client) use peers::Peers;
pub(crate) use state::State;

type Active<'d, T> = Option<(T, ready::Target<'d>)>;

pub struct Control<'step, 'w, 'd: 'w, P: Spec<'w, 'd>>(&'step mut Peers<'w, 'd, P>);

impl<'w, 'd: 'w, P: Spec<'w, 'd>> Control<'_, 'w, 'd, P> {
    pub fn session(&self) -> &P::App {
        &self.0.state.app
    }

    pub fn session_mut(&mut self) -> &mut P::App {
        &mut self.0.state.app
    }

    pub fn conn_mut(
        &mut self,
        conn: conn::Id<'d, P::Id>,
    ) -> Active<'d, &mut <P::App as app::Application<'w, 'd, P::Wire, P::Id>>::ConnState> {
        let links = &mut self.0.links;
        let ((native, _), (_, phase)) = links.pool.slab.get_mut(conn.target().parts())?;
        Some((phase.as_mut()?.as_mut(), native.wake_target()))
    }

    pub fn try_wake(&self, conn: conn::Id<'d, P::Id>) -> Result<(), conn::Id<'d, P::Id>> {
        let Some(((native, _), _)) = self.0.links.pool.slab.get(conn.target().parts()) else {
            return Err(conn);
        };
        native.wake_target().wake();
        Ok(())
    }
}

type Id<'w, 'd, P> = <P as Spec<'w, 'd>>::Id;
type Attempt<'w, 'd, P> = <P as Spec<'w, 'd>>::Attempt;
type Link<'w, 'd, P> = <<P as Spec<'w, 'd>>::Env as env::Spec>::Transport;
type Ready<'w, 'd, P> = <Link<'w, 'd, P> as dope_net::Transport>::Prepared;
type Found<'w, 'd, P> =
    <Attempt<'w, 'd, P> as attempt::Control<'d, Link<'w, 'd, P>, Id<'w, 'd, P>>>::Discovery;
pub trait Spec<'w, 'd: 'w>: Sized + crate::Sealed {
    type Id: Identity + 'd;
    type Wire: wire::Spec + 'd;
    type Env: env::Spec<Wire = Self::Wire>;
    type App: app::Application<'w, 'd, Self::Wire, Self::Id>;
    type Attempt: attempt::Control<'d, <Self::Env as env::Spec>::Transport, Self::Id>;
    type Side: Mode<'d, Self::Id>;
    type Feed;
}

pub struct Bundle<ID, N, S, E, X = side::Disabled, F = failures::Root>(
    crate::Family<(ID, N, S, E, X, F)>,
);

impl<ID, N, S, E, X, F> crate::Sealed for Bundle<ID, N, S, E, X, F> {}

impl<'w, 'd: 'w, ID: Identity + 'd, N, S, E: env::Spec, X, F> Spec<'w, 'd>
    for Bundle<ID, N, S, E, X, F>
where
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    type Id = ID;
    type Wire = E::Wire;
    type Env = E;
    type App = N;
    type Attempt = S;
    type Side = X;
    type Feed = F;
}

type Receipt<'w, 'd, ID, N, W> =
    <<<W as wire::Spec>::Receive as Policy<W>>::Publication as publish::Policy>::Receipt<
        <<<N as app::Application<'w, 'd, W, ID>>::Continuation as resume::Mode<
            'w, 'd, W, N, ID,
        >>::Observation as session::Observation<
            'd, N, <N as app::Application<'w, 'd, W, ID>>::ConnState, ID,
        >>::Receipt,
    >;
type Input = receive::Delivery<receive::Retained, false, false>;
type RecvStore<W> = <<<W as wire::Spec>::Receive as Policy<W>>::Reserve as Kind<W>>::Store<
    <Input as input::Mode<W>>::Storage,
>;
type Egress<'d, ID, T> = storage::Storage<
    'd,
    ID,
    T,
    (),
    { client::IOV_CAP },
    demand::Fallible,
    Option<Lease<'d, ID, { client::IOV_CAP }>>,
>;
type Storage<'w, 'd, ID, N, W> =
    <<N as app::Application<'w, 'd, W, ID>>::Continuation as resume::Mode<
        'w, 'd, W, N, ID,
    >>::Storage;

type Record<'w, 'd, ID, N, W> = (
    conn::State<side::Primary<'d, ID>>,
    Option<conn::Attached<'d, session::Connection<'w, 'd, ID, N, W>>>,
);

type Slot<'w, 'd, ID, N, W> = crate::Row<'w, 'd, ID, W, Record<'w, 'd, ID, N, W>>;

type Selected<'a, 'w, 'd, ID, N, W> = (
    tail::Slot<'a, Slot<'w, 'd, ID, N, W>, ID, ()>,
    recv::Borrow<'a, 'd, ID, RecvStore<W>, Receipt<'w, 'd, ID, N, W>>,
);
type Io<'a, 'w, 'd, ID, B, W> =
    pool::Io<'a, 'd, ID, Egress<'d, ID, B>, <W as wire::Spec>::Runtime<'w, 'd, ID>>;
