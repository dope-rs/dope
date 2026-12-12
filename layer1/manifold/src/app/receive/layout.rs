use std::mem;

use o3::buffer::resident;

use crate::app::receive::{Borrowed, Delivery, Failure, Outcome, Resources, Retained, Scoped};

const _: () = assert!(mem::size_of::<Outcome>() == mem::size_of::<Failure>());
const _: () = assert!(
    mem::size_of::<Delivery<Borrowed, false, false>>() == 0
        && mem::size_of::<Delivery<Borrowed, false, true>>() == 0
        && mem::size_of::<Delivery<Borrowed, true, true>>() == 0
        && mem::size_of::<Delivery<Scoped, false, false>>() == 0
        && mem::size_of::<Delivery<Scoped, true, true>>() == 0
        && mem::size_of::<Delivery<Retained, false, false>>() == 0
        && mem::size_of::<<Delivery<Borrowed, false, false> as Resources>::Authority<'_, ()>>()
            == 0
        && mem::size_of::<<Delivery<Borrowed, false, true> as Resources>::Authority<'_, ()>>() == 0
        && mem::size_of::<<Delivery<Borrowed, true, true> as Resources>::Authority<'_, ()>>() == 0
        && mem::size_of::<<Delivery<Retained, false, false> as Resources>::Authority<'_, ()>>()
            == 0
        && mem::size_of::<<Delivery<Scoped, false, false> as Resources>::Authority<'_, ()>>()
            == mem::size_of::<resident::Budget<'_, ()>>()
        && mem::size_of::<<Delivery<Scoped, true, true> as Resources>::Authority<'_, ()>>()
            == mem::size_of::<resident::Budget<'_, ()>>()
);
