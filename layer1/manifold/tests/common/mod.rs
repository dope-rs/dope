pub mod contract;
pub mod manifold;
pub mod scenario;

mod buffer;
pub mod observed;
pub mod oneshot;
pub mod requests;
pub mod resident;
mod sequence;

pub use buffer::Buffer;
pub use sequence::Sequence;

pub mod chain;
pub mod metadata;
pub mod rt;
pub mod segments;
pub mod wire;

use o3::buffer::{
    bytes::bounded::Value,
    storage::{self, provided},
};

type Received<'d> = Value<provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, ()>>>;
type Shared<'d> = Value<storage::Shared<provided::raw::Owner<'d, ()>>>;

use dope_core::dope_sys::table::token::host;
use dope_core::driver::retained::flight::Arena;

type Reported = <Arena as host::raw::Drain>::Reported;
