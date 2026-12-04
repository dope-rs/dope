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
    fn as_slice(&self) -> &[u8] {
        self.bytes.as_ref()
    }

    fn release(_: slot::Occupied<'_, Self>) -> send::Availability {
        send::Availability::Unchanged
    }
}

impl<const CAP: usize> send::Consume for Buffer<CAP> {
    fn consume_max(&mut self, max: transfer::Len) {
        let amount = transfer::Len::prefix(self.bytes.len(), max);
        let used = amount.into_raw();
        let len = self.bytes.len();
        self.bytes.backing_mut().copy_within(used..len, 0);
        self.bytes.truncate(len - used);
    }
}

impl<const CAP: usize> Buffer<CAP> {
    pub(crate) fn prepare<'a, I: send::Source<'a>>(&mut self, input: &mut progress::Input<'a, I>) {
        for part in input.take(self.bytes.available()) {
            assert!(self.bytes.write_slice(part.bytes()).is_ok());
        }
    }
}
