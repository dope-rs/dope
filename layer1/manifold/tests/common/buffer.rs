use {
    dope_core::io::transfer,
    dope_manifold::network::wire::send::{self, progress},
    o3::{
        base::marker::ThreadBound,
        buffer::{storage::inline, write::Sink as _},
        mem::slot,
    },
};

#[derive(Default)]
pub struct Buffer<const CAP: usize> {
    pub(crate) bytes: inline::Bytes<CAP, u16>,
    pub(crate) _thread: ThreadBound,
}

impl<const CAP: usize> send::Store for Buffer<CAP> {
    fn view(&self) -> transfer::View<'_> {
        transfer::View::prefix(self.bytes.as_ref())
    }

    fn release(_: slot::Occupied<'_, Self>) -> send::Availability {
        send::Availability::Unchanged
    }
    fn consume(done: send::Complete<'_, Self>) -> &mut Self {
        let (store, sent, left) = done.into_parts();
        let used = sent.into_raw();
        let left = left.map_or(0, |len| len.widen().get());
        store.bytes.backing_mut().copy_within(used..used + left, 0);
        store.bytes.truncate(left);
        store
    }
}

impl<const CAP: usize> send::Consume for Buffer<CAP> {}

impl<const CAP: usize> Buffer<CAP> {
    pub(crate) fn prepare<'a, I: send::Source<'a>>(&mut self, input: &mut progress::Input<'a, I>) {
        for part in input.take(self.bytes.available()) {
            assert!(self.bytes.write_slice(part.bytes()).is_ok());
        }
    }
}
