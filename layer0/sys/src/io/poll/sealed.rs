use crate::{
    Errno,
    io::poll::Entry,
    kernel::{self, errno},
};

pub(super) fn wait<S: errno::Source + ?Sized, E: From<Errno>>(
    entries: &mut [Entry<'_>],
    timeout: i32,
) -> Result<usize, E> {
    // SAFETY: Entry is transparent over pollfd. The caller admitted the count and
    // the exclusive slice retains every registration for the native call.
    unsafe {
        let result = libc::poll(entries.as_mut_ptr().cast(), entries.len() as _, timeout);
        Ok(kernel::raw::Status::new(result)
            .try_count::<S, E>()?
            .into_usize())
    }
}
