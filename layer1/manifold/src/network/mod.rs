pub mod client;
pub mod conn;
pub mod datagram;
pub mod listener;
pub mod wire;

use conn::{
    pool::recv::{self, input, storage::tail},
    setup,
    slot::types::Entry,
};
use dope_core::{
    dope_sys::io::reactor::event::kind,
    driver::route::Identity,
    io::{fd::handles, socket::pending},
};
use std::mem::ManuallyDrop;
use wire::receive::{Policy, reserve::Kind};

type Setup<'d> = setup::Setup<
    handles::Creation<'d>,
    handles::Descriptor<'d>,
    pending::raw::Owner<'d, kind::Tuning>,
    pending::raw::Owner<'d, kind::Connect, ()>,
>;

type Store<W, M> = <<<W as wire::Spec>::Receive as Policy<W>>::Reserve as Kind<W>>::Store<
    <M as input::Mode<W>>::Storage,
>;
type Tail<'w, 'd, ID, W, M> =
    <<M as input::Mode<W>>::Kind as input::Kind<W>>::Tail<'w, 'd, <ID as Identity>::Path>;
type Row<'w, 'd, ID, W, S, N = Setup<'d>> = ManuallyDrop<Entry<'w, 'd, ID, W, S, N>>;

type Resident<'w, 'd, ID, W, S, M, C = (), N = Setup<'d>> = tail::Table<
    Row<'w, 'd, ID, W, S, N>,
    ID,
    Tail<'w, 'd, ID, W, M>,
    recv::State<'d, Store<W, M>, C>,
>;
type Slot<'a, 'w, 'd, ID, W, S, M, N = Setup<'d>> =
    tail::Slot<'a, Row<'w, 'd, ID, W, S, N>, ID, Tail<'w, 'd, ID, W, M>>;
type Receive<'a, 'd, ID, W, M, C = ()> = recv::Borrow<'a, 'd, ID, Store<W, M>, C>;
