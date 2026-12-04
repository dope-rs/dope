use std::convert::Infallible;

use dope_core::driver::{self, route::Identity};

use crate::client::{close, conn};

pub mod raw;
pub mod work;

pub trait Resume<'d, N, S, ID: Identity + 'd>: Sized {
    fn resume<A: work::Admission>(
        pending: raw::Ready<'_, Self>,
        app: &mut N,
        state: &mut S,
        id: conn::Id<'d, ID>,
        work: &mut A,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    );
}

impl<'d, N, S, ID: Identity + 'd> Resume<'d, N, S, ID> for Infallible {
    fn resume<A: work::Admission>(
        mut pending: raw::Ready<'_, Self>,
        _: &mut N,
        _: &mut S,
        _: conn::Id<'d, ID>,
        _: &mut A,
        _: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) {
        match *pending.get_mut() {}
    }
}
