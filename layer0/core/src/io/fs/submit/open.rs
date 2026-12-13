use std::{marker, os::fd};

use dope_sys::io::file;
use o3::buffer::storage::text::Terminated;

use crate::{
    Backend,
    io::fs::{Dir, File, open, path},
};

type Options = <Backend as file::File>::Options;

/// The native storage and its destructor are identical for all completion types.
#[repr(C)]
pub struct OpenRequest<T = File> {
    directory: Dir,
    name: Terminated,
    beneath: Options,
    output: marker::PhantomData<fn() -> T>,
}

impl OpenRequest {
    /// Keeps the confined path non-following and close-on-exec for every opening policy.
    pub fn new(path: path::Confined, options: open::Options) -> Self {
        Self::at::<false>(path.directory, path.path.bytes.into(), options)
    }

    pub fn directory(path: path::Confined) -> OpenRequest<Dir> {
        OpenRequest::at::<false>(
            path.directory,
            path.path.bytes.into(),
            open::Options::new(open::Access::Directory),
        )
    }

    pub const fn has_suffix(&self) -> bool {
        self.name.has_suffix()
    }

    pub fn try_suffix(
        &mut self,
        suffix: Option<path::Component<'_>>,
    ) -> Result<(), path::RelativeOpenError> {
        if let Err(error) = self.name.try_suffix(path::Component::suffix(suffix)) {
            let (length, limit) = error.into_parts();
            return Err(path::RelativeOpenError::Length {
                length: length.get(),
                limit,
            });
        }
        Ok(())
    }
}

impl<T> OpenRequest<T> {
    pub(in crate::io::fs) fn at<const NO_SYMLINKS: bool>(
        dir: Dir,
        name: Terminated,
        options: open::Options,
    ) -> Self {
        let (flags, mode) = options.nofollow().lower();
        Self {
            directory: dir,
            name,
            beneath: Options::beneath::<NO_SYMLINKS>(flags, mode),
            output: marker::PhantomData,
        }
    }

    pub(super) fn native(&self) -> (fd::BorrowedFd<'_>, &std::ffi::CStr, &Options) {
        (
            fd::AsFd::as_fd(&self.directory),
            self.name.as_c_str(),
            &self.beneath,
        )
    }

    pub fn into_path(self) -> path::Confined {
        let bytes = self.name.into_boxed();
        path::Confined::new(self.directory, path::Owned { bytes })
    }
}
