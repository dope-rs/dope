use crate::{
    app::receive::Owned,
    client::{
        self,
        app::{self, resume},
        conn, session, side,
    },
    network::{
        conn::{
            egress::{
                metadata::Queue,
                reserve::demand,
                storage::{self, Lease},
            },
            pool::recv::{Borrow, input, storage::tail},
            slot::types,
        },
        wire::{
            self,
            receive::{Policy, publish, reserve::Kind},
        },
    },
};
use std::mem::ManuallyDrop;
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
pub(crate) use peers::Peers;
pub(crate) use state::State;

type Receipt<'w, 'd, ID, N, W> =
    <<<W as wire::Spec>::Receive as Policy<W>>::Publication as publish::Policy>::Receipt<
        <<<N as app::Application<'w, 'd, W, ID>>::Continuation as resume::Mode<
            'w, 'd, W, N, ID,
        >>::Observation as session::Observation<
            'd, N, <N as app::Application<'w, 'd, W, ID>>::ConnState, ID,
        >>::Receipt,
    >;
type RecvStore<W> = <<<W as wire::Spec>::Receive as Policy<W>>::Reserve as Kind<W>>::Store<
    <Owned as input::Mode<W>>::Storage,
>;
type Egress<'d, ID, T> = storage::Storage<
    'd,
    ID,
    T,
    (),
    { client::IOV_CAP },
    demand::Fallible,
    Option<Lease<'d, { client::IOV_CAP }>>,
>;
type Storage<'w, 'd, ID, N, W> =
    <<N as app::Application<'w, 'd, W, ID>>::Continuation as resume::Mode<
        'w, 'd, W, N, ID,
    >>::Storage;

type Record<'w, 'd, ID, N, W> =
    conn::State<'d, session::Connection<'w, 'd, ID, N, W>, side::Primary<'d, ID>>;

type Slot<'w, 'd, ID, N, W> = types::Entry<'w, 'd, ID, W, Record<'w, 'd, ID, N, W>>;

type Resident<'a, 'w, 'd, ID, N, W> = tail::Slot<
    'a,
    ManuallyDrop<Slot<'w, 'd, ID, N, W>>,
    ID,
    <<Owned as input::Mode<W>>::Kind as input::Kind<W>>::Tail<'w, 'd>,
>;

type Receive<'a, 'w, 'd, ID, N, W> = Borrow<'a, 'd, ID, RecvStore<W>, Receipt<'w, 'd, ID, N, W>>;

type Selected<'a, 'w, 'd, ID, N, W> = (
    Resident<'a, 'w, 'd, ID, N, W>,
    Receive<'a, 'w, 'd, ID, N, W>,
);
type Io<'a, 'w, 'd, ID, B, W> = crate::network::conn::pool::Io<
    'a,
    'd,
    ID,
    Egress<'d, ID, B>,
    <W as wire::Spec>::Runtime<'w, 'd, ID>,
>;
