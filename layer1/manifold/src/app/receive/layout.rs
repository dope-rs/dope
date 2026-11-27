use std::mem;

use o3::buffer::resident;

use crate::app::receive::{
    Borrowed, Coupled, Failure, Outcome, Owned, Resources, Scoped,
};

const _: () = assert!(mem::size_of::<Outcome>() == mem::size_of::<Failure>());
const _: () = assert!(
    mem::size_of::<Borrowed>() == 0
        && mem::size_of::<Coupled>() == 0
        && mem::size_of::<Coupled<true>>() == 0
        && mem::size_of::<Scoped>() == 0
        && mem::size_of::<Scoped<true>>() == 0
        && mem::size_of::<Owned>() == 0
        && mem::size_of::<<Borrowed as Resources>::Authority<'static>>() == 0
        && mem::size_of::<<Coupled as Resources>::Authority<'static>>() == 0
        && mem::size_of::<<Coupled<true> as Resources>::Authority<'static>>() == 0
        && mem::size_of::<<Owned as Resources>::Authority<'static>>() == 0
        && mem::size_of::<<Scoped as Resources>::Authority<'static>>()
            == mem::size_of::<resident::Budget<'static>>()
        && mem::size_of::<<Scoped<true> as Resources>::Authority<'static>>()
            == mem::size_of::<resident::Budget<'static>>()
);
