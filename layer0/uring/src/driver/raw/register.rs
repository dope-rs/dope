use crate::driver::engine::Engine;
use dope_sys::{
    engine::{self, register, ring},
    io::reactor::submit::Queue as _,
    ring::ready::Ready as _,
};

impl<C: ring::Context> engine::raw::Register for Engine<C> {
    unsafe fn register(&mut self, source: register::Source<'_>) -> Result<(), register::Error> {
        let vacancy = self
            .ring
            .submission()
            .try_one()
            .map_err(register::Error::Full)?;
        // SAFETY: the caller retains this exact descriptor through quiescence.
        unsafe { super::arm(vacancy, source) };
        Ok(())
    }
}
