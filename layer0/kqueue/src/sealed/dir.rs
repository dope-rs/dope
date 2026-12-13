use std::{
    convert::Infallible,
    iter,
    os::fd::{AsRawFd as _, BorrowedFd, IntoRawFd as _, OwnedFd},
    ptr, slice,
};

use dope_sys::{
    Errno,
    io::file::{
        self, native,
        watch::{Event, Records},
    },
    kernel,
};

use crate::Backend;

#[derive(Debug)]
pub struct Dir(ptr::NonNull<libc::DIR>);

pub struct Cursor<'a>(&'a mut Dir);

impl Drop for Dir {
    fn drop(&mut self) {
        // SAFETY: this exclusive owner releases the native stream exactly once.
        // Drop cannot report close errors; retrying could close a reused descriptor.
        let _ = unsafe { libc::closedir(self.0.as_ptr()) };
    }
}

// SAFETY: fdopendir owns one stable directory descriptor on success; the native
// stream retains each returned name until the next read or its exclusive drop.
impl native::Dir for Backend {
    type Stream = Dir;
    type Cursor<'a> = Cursor<'a>;
    type Watch = Infallible;
    type Events<'a> = iter::Empty<Event<'a>>;

    fn watch_events<'a>(watch: &Self::Watch, _: Records<'a>) -> Self::Events<'a> {
        match *watch {}
    }

    fn open_dir<E: From<Errno>>(path: &std::ffi::CStr) -> Result<Dir, file::OpenError<E>>
    where
        Self: file::File,
    {
        unsafe {
            match ptr::NonNull::new(libc::opendir(path.as_ptr())) {
                Some(stream) => Ok(Dir(stream)),
                None => Err(file::OpenError::Syscall(E::from(Errno::from(
                    kernel::raw::Code::last::<Self>(),
                )))),
            }
        }
    }

    fn from_fd<E: From<Errno>>(file: OwnedFd) -> Result<Dir, file::OpenError<E>> {
        let stream = unsafe {
            match ptr::NonNull::new(libc::fdopendir(file.as_raw_fd())) {
                Some(stream) => stream,
                None => {
                    let error = kernel::raw::Code::last::<Self>();
                    return Err(file::OpenError::Syscall(E::from(Errno::from(error))));
                }
            }
        };
        let _ = file.into_raw_fd();
        Ok(Dir(stream))
    }

    fn entries(stream: &mut Dir) -> (BorrowedFd<'_>, Cursor<'_>) {
        // SAFETY: the uniquely owned native stream retains its live nonnegative descriptor.
        let fd = unsafe { BorrowedFd::borrow_raw(libc::dirfd(stream.0.as_ptr())) };
        (fd, Cursor(stream))
    }

    fn next<'a>(cursor: &'a mut Cursor<'_>) -> Result<Option<file::Entry<'a>>, Errno> {
        let stream = &mut *cursor.0;
        // SAFETY: this slot belongs to the calling thread for this synchronous read.
        let entry = unsafe {
            let errno = libc::__error();
            errno.write(0);
            match ptr::NonNull::new(libc::readdir(stream.0.as_ptr())) {
                Some(entry) => entry,
                None => {
                    return match kernel::raw::Code::from_native(errno.read() as libc::intptr_t) {
                        Some(error) => Err(error.into()),
                        None => Ok(None),
                    };
                }
            }
        };
        let (name, kind) = unsafe {
            let len = usize::from(ptr::addr_of!((*entry.as_ptr()).d_namlen).read()) + 1;
            let bytes = ptr::addr_of!((*entry.as_ptr()).d_name).cast();
            let name =
                std::ffi::CStr::from_bytes_with_nul_unchecked(slice::from_raw_parts(bytes, len));
            (name, ptr::addr_of!((*entry.as_ptr()).d_type).read())
        };
        Ok(Some(file::Entry {
            name,
            kind: file::Kind::from_dirent(kind),
        }))
    }
}
