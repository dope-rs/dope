use std::{marker, mem, os::fd};

use dope_sys::io::{file, reactor::event::kind};
use o3::{
    alloc,
    buffer::bytes::{
        Prefix,
        bounded::{MAX, Value},
    },
};

use crate::{
    Backend,
    driver::{self, life::native::host::Host, result, retained::flight, route},
    io::fs::{Dir, File, Offset, open, path},
};

type Options = <Backend as file::File>::Options;

/// The native storage and its destructor are identical for all completion types.
#[repr(C)]
pub struct OpenRequest<T = File> {
    directory: Dir,
    name: Vec<u8>,
    beneath: Options,
    suffix: u8,
    output: marker::PhantomData<fn() -> T>,
}

impl OpenRequest {
    /// Keeps the confined path non-following and close-on-exec for every opening policy.
    pub fn new(path: path::Confined, options: open::Options) -> Self {
        // SAFETY: the confined name is a C string and has no replaceable suffix.
        unsafe { Self::at::<false>(path.directory, path.path.into_vec(), options, 0) }
    }

    pub fn directory(path: path::Confined) -> OpenRequest<Dir> {
        // SAFETY: the confined name is a C string and has no replaceable suffix.
        unsafe {
            OpenRequest::at::<false>(
                path.directory,
                path.path.into_vec(),
                open::Options::new(open::Access::Directory),
                0,
            )
        }
    }
    pub const fn has_suffix(&self) -> bool {
        self.suffix != 0
    }

    pub fn try_suffix(
        &mut self,
        suffix: Option<path::Component<'_>>,
    ) -> Result<(), path::RelativeOpenError> {
        let suffix = suffix.as_ref().map_or(&[][..], path::Component::as_bytes);
        let previous = usize::from(self.suffix);
        if suffix.len() > previous {
            return Err(path::RelativeOpenError::Length {
                length: suffix.len(),
                limit: previous,
            });
        }
        let name = &mut self.name;
        let start = name.len() - 1 - previous;
        let end = start + suffix.len();
        name[start..end].copy_from_slice(suffix);
        name[end] = 0;
        name.truncate(end + 1);
        self.suffix = suffix.len() as u8;
        Ok(())
    }
}

impl<T> OpenRequest<T> {
    /// # Safety
    /// `name` is a C string and `suffix` is the length of its replaceable tail.
    pub(super) unsafe fn at<const NO_SYMLINKS: bool>(
        dir: Dir,
        name: Vec<u8>,
        options: open::Options,
        suffix: u8,
    ) -> Self {
        let (flags, mode) = options.nofollow().lower();
        Self {
            directory: dir,
            name,
            beneath: Options::beneath::<NO_SYMLINKS>(flags, mode),
            suffix,
            output: marker::PhantomData,
        }
    }

    fn native(&self) -> (fd::BorrowedFd<'_>, &std::ffi::CStr, &Options) {
        use std::ffi::CStr;

        // SAFETY: construction and suffix replacement preserve the only terminator.
        let name = unsafe { CStr::from_bytes_with_nul_unchecked(&self.name) };
        (fd::AsFd::as_fd(&self.directory), name, &self.beneath)
    }

    pub fn into_path(self) -> path::Confined {
        // SAFETY: construction and suffix replacement preserve the only terminator.
        let bytes = unsafe { path::ffi::from_vec(self.name) };
        path::Confined::new(self.directory, path::Owned { bytes })
    }
}

impl OpenRequest<Dir> {
    /// # Safety
    /// `file` is the successful original native completion of this request.
    pub unsafe fn try_complete(&self, file: File) -> Result<Dir, alloc::Exhausted> {
        Dir::try_new(file.into())
    }
}

/// File effects using the driver's retained flight slots.
#[repr(transparent)]
pub struct Submit<'s, 'd, Tag: route::Tag>(&'s flight::raw::Slots<'d, Tag>);

impl<'s, 'd, Tag: route::Tag> Submit<'s, 'd, Tag> {
    pub const fn new(slots: &'s flight::raw::Slots<'d, Tag>) -> Self {
        Self(slots)
    }

    /// # Safety
    /// The target and slots belong to this driver. Retain the open request
    /// through terminal completion or driver quiescence.
    pub unsafe fn try_open<T>(
        &self,
        driver: &mut driver::Local<'d>,
        request: &OpenRequest<T>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Open>, result::SubmitError>
    where
        Tag: route::Select<kind::Open>,
    {
        use dope_sys::engine::admit::raw::Retain;

        let (native, reserved) = self.0.admit(driver, target.operation::<kind::Open>())?;
        let (dir, path, options) = request.native();
        // SAFETY: the caller retains these resources for the whole flight.
        unsafe { Retain::<Host>::open(native, dir, path, options, flight::Echo::from(&reserved)) };
        Ok(reserved.into())
    }

    /// # Safety
    /// The target and slots belong to this driver. Retain the descriptor and exclusive output
    /// through terminal completion or driver quiescence.
    pub unsafe fn try_read_at(
        &self,
        driver: &mut driver::Local<'d>,
        fd: fd::BorrowedFd<'_>,
        output: Value<&mut [mem::MaybeUninit<u8>]>,
        offset: Offset,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Read>, result::SubmitError>
    where
        Tag: route::Select<kind::Read>,
    {
        use dope_sys::engine::admit::raw::Retain;

        let (native, reserved) = self.0.admit(driver, target.operation::<kind::Read>())?;
        // SAFETY: the caller retains these resources for the whole flight.
        unsafe {
            Retain::<Host>::read_at(native, fd, output, offset.0, flight::Echo::from(&reserved))
        };
        Ok(reserved.into())
    }

    /// # Safety
    /// The target and slots belong to this driver. Retain the watch and exclusive output
    /// through terminal completion or driver quiescence.
    pub unsafe fn try_watch(
        &self,
        driver: &mut driver::Local<'d>,
        watch: &<Backend as file::raw::Directory>::Watch,
        output: Value<&mut [mem::MaybeUninit<u8>]>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Read>, result::SubmitError>
    where
        Tag: route::Select<kind::Read>,
    {
        use dope_sys::engine::admit::raw::Retain;

        let (native, reserved) = self.0.admit(driver, target.operation::<kind::Read>())?;
        // SAFETY: the caller retains these resources for the whole flight.
        unsafe { Retain::<Host>::watch(native, watch, output, flight::Echo::from(&reserved)) };
        Ok(reserved.into())
    }

    /// # Safety
    /// The target and slots belong to this driver. Retain the descriptor and immutable input
    /// through terminal completion or driver quiescence.
    pub unsafe fn try_write_at(
        &self,
        driver: &mut driver::Local<'d>,
        fd: fd::BorrowedFd<'_>,
        input: Prefix<'_, MAX>,
        offset: Offset,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Write>, result::SubmitError>
    where
        Tag: route::Select<kind::Write>,
    {
        use dope_sys::engine::admit::raw::Retain;

        let (native, reserved) = self.0.admit(driver, target.operation::<kind::Write>())?;
        // SAFETY: the caller retains these resources for the whole flight.
        unsafe {
            Retain::<Host>::write_at(native, fd, input, offset.0, flight::Echo::from(&reserved))
        };
        Ok(reserved.into())
    }

    /// # Safety
    /// The target and slots belong to this driver. Retain the descriptor and exclusive output
    /// through terminal completion or driver quiescence.
    pub unsafe fn try_metadata(
        &self,
        driver: &mut driver::Local<'d>,
        fd: fd::BorrowedFd<'_>,
        output: &mut <Backend as file::File>::Metadata,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Sync>, result::SubmitError>
    where
        Tag: route::Select<kind::Sync>,
    {
        use dope_sys::engine::admit::raw::Retain;

        let (native, reserved) = self.0.admit(driver, target.operation::<kind::Sync>())?;
        // SAFETY: the caller retains these resources for the whole flight.
        unsafe { Retain::<Host>::metadata(native, fd, output, flight::Echo::from(&reserved)) };
        Ok(reserved.into())
    }

    /// # Safety
    /// The target and slots belong to this driver. Retain the descriptor
    /// through terminal completion or driver quiescence.
    pub unsafe fn try_sync(
        &self,
        driver: &mut driver::Local<'d>,
        fd: fd::BorrowedFd<'_>,
        mode: file::Sync,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Sync>, result::SubmitError>
    where
        Tag: route::Select<kind::Sync>,
    {
        use dope_sys::engine::admit::raw::Retain;

        let (native, reserved) = self.0.admit(driver, target.operation::<kind::Sync>())?;
        // SAFETY: the caller retains these resources for the whole flight.
        unsafe { Retain::<Host>::sync(native, fd, mode, flight::Echo::from(&reserved)) };
        Ok(reserved.into())
    }

    /// # Safety
    /// The target and slots belong to this driver. Retain the directory and both names
    /// through terminal completion or driver quiescence.
    pub unsafe fn try_rename(
        &self,
        driver: &mut driver::Local<'d>,
        rename: path::Rename<'_>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Sync>, result::SubmitError>
    where
        Tag: route::Select<kind::Sync>,
    {
        use dope_sys::engine::admit::raw::Retain;

        let (native, reserved) = self.0.admit(driver, target.operation::<kind::Sync>())?;
        // SAFETY: the caller retains these resources for the whole flight.
        unsafe {
            Retain::<Host>::rename(
                native,
                fd::AsFd::as_fd(rename.directory()),
                rename.old(),
                rename.new_name(),
                flight::Echo::from(&reserved),
            )
        };
        Ok(reserved.into())
    }

    /// # Safety
    /// The target and slots belong to this driver. Retain the directory and name
    /// through terminal completion or driver quiescence.
    pub unsafe fn try_unlink(
        &self,
        driver: &mut driver::Local<'d>,
        entry: path::Entry<'_>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Sync>, result::SubmitError>
    where
        Tag: route::Select<kind::Sync>,
    {
        use dope_sys::engine::admit::raw::Retain;

        let (native, reserved) = self.0.admit(driver, target.operation::<kind::Sync>())?;
        // SAFETY: the caller retains these resources for the whole flight.
        unsafe {
            Retain::<Host>::unlink(
                native,
                fd::AsFd::as_fd(entry.directory()),
                entry.name(),
                flight::Echo::from(&reserved),
            )
        };
        Ok(reserved.into())
    }
}
