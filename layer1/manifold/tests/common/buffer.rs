use {
    dope_core::io::transfer,
    dope_manifold::network::wire::send::{self, progress},
    o3::{base::marker::ThreadBound, buffer::storage::inline, mem::slot},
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
    fn try_advance(
        &mut self,
        sent: transfer::Len,
        limit: transfer::Len,
    ) -> Result<(), send::Excess> {
        let left = limit.checked_sub(sent).ok_or(send::Excess)?;
        self.bytes
            .backing_mut()
            .copy_within(sent.into_raw()..limit.into_raw(), 0);
        self.bytes.truncate(left.into_raw());
        Ok(())
    }
}

impl<const CAP: usize> send::Consume for Buffer<CAP> {}

impl<const CAP: usize> Buffer<CAP> {
    pub(crate) fn prepare<'a, I: send::Source<'a>>(
        &mut self,
        input: &mut progress::Input<'a, I>,
    ) -> usize {
        let start = self.bytes.len();
        let mut out = &mut self.bytes.backing_mut()[start..];
        let Ok(n) = input.write_to(transfer::Len::MAX, &mut out) else {
            unreachable!("slice")
        };
        self.bytes.fit(n).commit();
        n
    }
}
