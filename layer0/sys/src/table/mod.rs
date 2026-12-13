pub mod change;
pub mod closed;
pub mod permit;
pub mod reclaim;
pub mod registry;
pub mod token;

/// Exact in-memory descriptor installation failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum Install<S> {
    Index(S),
    Occupied(S),
}

const _: () = assert!(std::mem::size_of::<Install<u32>>() == 2 * std::mem::size_of::<u32>());
