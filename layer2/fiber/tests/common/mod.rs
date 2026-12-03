pub mod file;
pub mod network;
pub mod schedule;
pub mod storage;

pub mod runtime;

use o3::buffer::{
    bytes::bounded::Value,
    storage::{self, provided},
};

type Received<'d> = Value<provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, ()>>>;
type Shared<'d> = Value<storage::Shared<provided::raw::Owner<'d, ()>>>;

use dope::core::dope_sys::table::token::host;
use dope::core::driver::retained::flight::Arena;

type Reported = <Arena as host::raw::Drain>::Reported;
