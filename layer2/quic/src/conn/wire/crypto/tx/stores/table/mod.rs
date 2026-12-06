use crate::conn::{
    machine::storage::compact,
    wire::crypto::tx::stores::{Entry, Flight, Key},
};
use o3::{base::num::Generation, depot::queue::indexed::keyed};

pub(in crate::conn) mod prepared;
mod sealed;
pub(in crate::conn) use crate::conn::wire::crypto::tx::stores::table::sealed::set::Set;

type Queue = keyed::Fifo<Key, Flight>;
type Entries = compact::raw::Core<Entry, Generation>;
type Occupied<'a> = compact::raw::Occupied<'a, Entry, Generation>;

struct Epoch {
    head: Option<Key>,
    tail: Option<Key>,
    ready: Queue,
    flights: Queue,
    probe: Option<Key>,
}

impl Epoch {
    const fn new() -> Self {
        Self {
            head: None,
            tail: None,
            ready: Queue::new(),
            flights: Queue::new(),
            probe: None,
        }
    }
}

const _: () = assert!(size_of::<Epoch>() == 5 * size_of::<usize>());
