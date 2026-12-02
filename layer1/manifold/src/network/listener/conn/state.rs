use std::mem;

use dope_core::driver::route::{Identity, KeyTag};
use dope_net::link::egress::data;

use crate::network::listener::{conn, runtime::accept, writer::state};

pub(crate) struct State<'d, ID: Identity, C> {
    pub(in crate::network::listener) conn: C,
    pub(in crate::network::listener) admission: Option<accept::Admission<'d, ID>>,
}

pub(crate) struct Control<'d, B: data::raw::Payload<'d>, K: Copy> {
    pub(in crate::network::listener) send: state::Send<'d, B, K>,
    pub(in crate::network::listener) failure: Option<conn::Failure>,
}

impl<'d, B: data::raw::Payload<'d>, K: Copy> Default for Control<'d, B, K> {
    fn default() -> Self {
        Self {
            send: state::Send::new(None),
            failure: None,
        }
    }
}

impl<'d, B: data::raw::Payload<'d>, K: Copy> Control<'d, B, K> {
    pub(in crate::network::listener) fn fail(&mut self, failure: conn::Failure) {
        self.failure.get_or_insert(failure);
    }
}

const _: () = {
    assert!(mem::size_of::<crate::app::receive::Failure>() == 6 * mem::size_of::<usize>());
    assert!(
        mem::size_of::<Option<conn::Failure>>() == mem::size_of::<crate::app::receive::Failure>()
    );
    type Stored = State<'static, KeyTag<0>, ()>;
    let fields =
        mem::size_of::<()>() + mem::size_of::<Option<accept::Admission<'static, KeyTag<0>>>>();
    assert!(mem::size_of::<Stored>() == fields.next_multiple_of(mem::align_of::<Stored>()));
};
