pub mod client;
pub mod conn;
pub mod datagram;
pub mod listener;
pub mod wire;

use conn::{
    pool::recv::{self, input, storage::tail},
    slot::types::Entry,
};
use std::mem::ManuallyDrop;
use wire::receive::{Policy, reserve::Kind};

type Store<W, M> = <<<W as wire::Spec>::Receive as Policy<W>>::Reserve as Kind<W>>::Store<
    <M as input::Mode<W>>::Storage,
>;
type Tail<'w, 'd, W, M> = <<M as input::Mode<W>>::Kind as input::Kind<W>>::Tail<'w, 'd>;
type Row<'w, 'd, ID, W, S> = ManuallyDrop<Entry<'w, 'd, ID, W, S>>;

type Resident<'w, 'd, ID, W, S, M, C = ()> =
    tail::Table<Row<'w, 'd, ID, W, S>, ID, Tail<'w, 'd, W, M>, recv::State<'d, Store<W, M>, C>>;
type Slot<'a, 'w, 'd, ID, W, S, M> = tail::Slot<'a, Row<'w, 'd, ID, W, S>, ID, Tail<'w, 'd, W, M>>;
type Receive<'a, 'd, ID, W, M, C = ()> = recv::Borrow<'a, 'd, ID, Store<W, M>, C>;
