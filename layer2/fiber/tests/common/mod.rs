pub mod file;
pub mod network;
pub mod schedule;
pub mod storage;

pub mod runtime;

use dope_core::driver::route::{Identity, KeyTag};
use o3::base::cell::region;
use o3::buffer::{
    bytes::bounded::Value,
    storage::{Shared, provided},
};

type Received<'d, A = provided::raw::Open> =
    Value<provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, A, ()>>>;
type Retained<'d> = Value<Shared<provided::raw::Owner<'d, provided::raw::Open, ()>>>;
type Path = <KeyTag<0> as Identity>::Path;

pub trait First<'d>: Sized {
    fn route(self) -> region::Seed<'d, Path>;

    fn key(self) -> region::Seed<'d, (Path, ())> {
        self.route().split().1
    }
}

impl<'d> First<'d> for region::Seed<'d, ((), ())> {
    fn route(self) -> region::Seed<'d, Path> {
        self.split().1.split().1.rank::<0>()
    }
}

use dope::core::dope_sys::table::token::host;
use dope::core::driver::retained::flight::Arena;

type Reported = <Arena as host::raw::Drain>::Reported;
