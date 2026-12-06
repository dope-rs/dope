use crate::conn::output::control;
use crate::conn::stream::resident::slot;
use crate::conn::stream::resident::slot::store::recv::map::views;
use crate::conn::stream::resident::slot::store::recv::{self, map};
use crate::stream;
use o3::depot;

/// Exclusive owners required to detach and recycle one receive entry.
pub(in crate::conn) struct Recycle<'a, B: stream::Recv> {
    control: &'a mut control::State,
    ranges: &'a depot::raw::Arena<map::Node<B>, map::Tag>,
}

pub(in crate::conn) struct Fresh<'a, B: stream::Recv> {
    ranges: &'a depot::raw::Arena<map::Node<B>, map::Tag>,
}

impl<'a, B: stream::Recv> Fresh<'a, B> {
    pub(in crate::conn::stream::resident::slot::store::recv::map) fn new(
        ranges: &'a depot::raw::Arena<map::Node<B>, map::Tag>,
    ) -> Self {
        Self { ranges }
    }
}

impl<B: stream::Recv> slot::Recycle for Fresh<'_, B> {
    type Value = recv::Entry<B>;

    fn recycle(self, value: &mut Self::Value) {
        reset(value, self.ranges);
        value.control_flags = 0;
    }
}

impl<'a, B: stream::Recv> Recycle<'a, B> {
    pub(in crate::conn::stream::resident::slot::store::recv::map) fn new(
        control: &'a mut control::State,
        ranges: &'a depot::raw::Arena<map::Node<B>, map::Tag>,
    ) -> Self {
        Self { control, ranges }
    }
}

impl<B: stream::Recv> slot::Recycle for Recycle<'_, B> {
    type Value = recv::Entry<B>;

    fn recycle(self, value: &mut Self::Value) {
        value.retire(self.control);
        reset(value, self.ranges);
    }
}

fn reset<B: stream::Recv>(
    value: &mut recv::Entry<B>,
    arena: &depot::raw::Arena<map::Node<B>, map::Tag>,
) {
    map::raw::clear(&mut views::Write {
        entry: value,
        arena,
    });
    value.buffer.next = 0;
    value.state.recycle();
}
