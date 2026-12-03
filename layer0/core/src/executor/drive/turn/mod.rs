use std::mem;

use dope_sys::io::reactor::event;

use crate::driver::retained::flight;

pub mod modes;
pub(crate) mod routes;
pub mod scope;

const _: () = {
    assert!(
        mem::size_of::<Option<event::raw::Completion<'static, flight::Complete<'static>>>>()
            == mem::size_of::<event::raw::Completion<'static, flight::Complete<'static>>>()
    );
    assert!(
        mem::align_of::<Option<event::raw::Completion<'static, flight::Complete<'static>>>>()
            == mem::align_of::<event::raw::Completion<'static, flight::Complete<'static>>>()
    );
};
