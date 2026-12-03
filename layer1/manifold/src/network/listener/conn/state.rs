use std::mem;

use dope_net::link::egress::data;

use crate::network::listener::{conn, writer::state};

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
};
