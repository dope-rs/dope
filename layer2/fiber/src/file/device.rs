use dope::file;
use std::{os::fd, rc};

/// a descriptor whose bytes have no place: a tun, a pipe, a local socket
///
/// ```
/// use dope_fiber::file::{Device, Fault, Files};
///
/// #[dope_fiber::fiber]
/// async fn count(files: Files<1, 4096>, pipe: Device) -> Result<usize, Fault> {
///     let mut count = 0;
///     loop {
///         match files.next(&pipe, 4096).await?.len() {
///             0 => return Ok(count),
///             more => count += more,
///         }
///     }
/// }
/// ```
#[derive(Clone)]
pub struct Device(pub(super) rc::Rc<file::File>);

impl From<fd::OwnedFd> for Device {
    fn from(file: fd::OwnedFd) -> Self {
        Self(rc::Rc::new(file.into()))
    }
}

impl fd::AsFd for Device {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        self.0.as_fd()
    }
}
