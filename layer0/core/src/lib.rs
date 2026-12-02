//! Ownership and lifetime contracts.

pub mod client;
pub mod control;
pub mod driver;
pub mod executor;
pub mod io;
pub mod platform;
pub mod random;
pub mod signal;
pub mod topology;

pub use dope_sys::{self, Errno};
use dope_sys::{
    engine::{Removal, Source, Storage},
    table::permit,
};
use driver::{
    life::native::{create, host::Host},
    receive,
    result::{IoOperation, Kernel},
    schedule::ready::Stored,
};
pub use o3;

type Engine = <Backend as Source<Host<Backend>>>::Backend;
type Resources =
    <Backend as Storage<Host<Backend>, create::Failure, (IoOperation, Kernel)>>::Cleanup;
type Released =
    <Backend as Storage<Host<Backend>, create::Failure, (IoOperation, Kernel)>>::Release;
type RemoveSlot = <Backend as Removal>::Slot;
type Permits = <Backend as permit::Source>::Queue<Stored, receive::Index>;

/// Failure from the first or second branch of a statically composed operation.
#[derive(Debug)]
pub enum BranchError<A, B> {
    /// The first branch failed.
    First(A),
    /// The second branch failed.
    Second(B),
}

impl<A, B> From<std::convert::Infallible> for BranchError<A, B> {
    fn from(value: std::convert::Infallible) -> Self {
        match value {}
    }
}

cfg_select! {
    target_os = "linux" => {
        pub type Backend = dope_uring::Uring;
        pub use dope_uring::try_crc32;
        use dope_uring::watch;
        mod ring;
        use ring as completion;
    }
    target_os = "macos" => {
        pub type Backend = dope_kqueue::Kqueue;
        type Buffer = <Engine as dope_sys::engine::Buffer>::Token;
        pub use dope_kqueue::try_crc32;
        use dope_kqueue::watch;
        mod poll;
        use poll as completion;
    }
}
