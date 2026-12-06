use std::mem;

use crate::io::event::Output;

pub mod modes;
pub(crate) mod routes;
pub mod scope;

const _: () = {
    assert!(mem::size_of::<Option<Output<'static>>>() == mem::size_of::<Output<'static>>());
    assert!(mem::align_of::<Option<Output<'static>>>() == mem::align_of::<Output<'static>>());
};
