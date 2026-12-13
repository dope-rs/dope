use crate::{
    reactor::{read, ready::delivery::entry, retry},
    table::{self, change},
};
use dope_sys::{io::reactor::ready, memory::buffer};
use o3::depot;

type Slots<C> = <<C as entry::Context>::Reader as read::Context>::Slots;
type Operation<C> = <<C as entry::Context>::Reader as read::Context>::Operation;

pub trait Layout: entry::Context<Writer: retry::Context<Operation = Operation<Self>>> {
    type Receive: buffer::Layout;
    type Capacity: depot::raw::Count;
    type PollFailure: ready::Failure<
            Index = <Slots<Self> as change::Slots>::Index,
            Missing = <Slots<Self> as table::Slots>::Missing,
            Operation = Operation<Self>,
        >;
}
