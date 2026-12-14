use crate::conn::output::control;
use crate::conn::stream::resident::slot;
use crate::conn::stream::resident::slot::store::recv::{self, state::Signal};
use crate::stream;
use std::marker::PhantomData;

/// Exclusive owners required to detach and recycle one receive entry.
pub(in crate::conn) struct Recycle<'a, B: stream::Recv> {
    control: &'a mut control::State,
    buffer: PhantomData<fn() -> B>,
}

impl<'a, B: stream::Recv> Recycle<'a, B> {
    pub(in crate::conn::stream::resident::slot::store::recv::map) fn new(
        control: &'a mut control::State,
    ) -> Self {
        Self {
            control,
            buffer: PhantomData,
        }
    }
}

impl<B: stream::Recv> slot::Recycle for Recycle<'_, B> {
    type Value = recv::Entry<B>;

    fn recycle(self, value: &mut Self::Value) {
        value.state.replace(self.control, Signal::Limit(None));
        value.buffer.next = 0;
        value.state.recycle();
    }
}
