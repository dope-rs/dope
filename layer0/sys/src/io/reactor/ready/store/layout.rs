use crate::{
    io::reactor::{
        read,
        ready::{self, delivery::entry},
        retry,
    },
    memory,
    table::{self, change},
};
use o3::depot;

type Slots<C> = <<C as entry::Context>::Reader as read::Context>::Slots;
type Operation<C> = <<C as entry::Context>::Reader as read::Context>::Operation;

pub trait Layout: entry::Context<Writer: retry::Context<Operation = Operation<Self>>> {
    type Receive: memory::raw::Layout;
    type Capacity: depot::raw::Count;
    type PollFailure: ready::Failure<
            Index = <Slots<Self> as change::raw::Slots>::Index,
            Missing = <Slots<Self> as table::raw::Slots>::Missing,
            Operation = Operation<Self>,
        >;
}
