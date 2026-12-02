use std::mem;

use crate::io::Event;

pub mod modes;
mod native;
pub(crate) mod routes;
pub mod scope;

const _: () = {
    assert!(mem::size_of::<Option<Event<'static>>>() == mem::size_of::<Event<'static>>());
    assert!(mem::align_of::<Option<Event<'static>>>() == mem::align_of::<Event<'static>>());
};
