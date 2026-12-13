use std::ops;

use o3::{
    alloc::{self, array},
    depot::capacity::Count,
};

use crate::{driver::settings, io::fd::domain::Index};

pub(super) mod outbound;

pub(super) fn mapping(
    layout: settings::FileSlots,
) -> Result<array::raw::Block<Index, Count>, alloc::Error> {
    let mut slots = layout
        .capacity()
        .into_iter()
        .skip(layout.accept().count().get());
    let mut fill =
        array::raw::Fill::new(array::raw::Block::try_new(layout.outbound().count(), ())?);
    loop {
        fill = match fill.next() {
            ops::ControlFlow::Continue(vacant) => {
                let Some(slot) = slots.next() else {
                    unreachable!("capacity")
                };
                vacant.insert(Index(slot))
            }
            ops::ControlFlow::Break(block) => return Ok(block),
        };
    }
}
