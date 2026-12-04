use std::{marker, os::fd};

use dope_sys::io::{file, reactor::event::kind, request::Request};
use o3::alloc;

use crate::{
    Backend,
    driver::route,
    io::fs::{Dir, File, Submission, open, path},
};

pub struct OpenRequest<T = File> {
    path: path::Confined,
    beneath: <Backend as file::File>::Options,
    output: marker::PhantomData<fn() -> T>,
}

impl OpenRequest {
    /// Keeps the confined path non-following and close-on-exec for every opening policy.
    pub fn new(path: path::Confined, options: open::Options) -> Self {
        let (flags, mode) = options.nofollow().lower();
        Self {
            path,
            beneath: <<Backend as file::File>::Request<'_> as Request>::options(flags, mode),
            output: marker::PhantomData,
        }
    }

    pub fn directory(path: path::Confined) -> OpenRequest<Dir> {
        let (flags, mode) = open::Options::new(open::Access::Directory)
            .nofollow()
            .lower();
        OpenRequest {
            path,
            beneath: <<Backend as file::File>::Request<'_> as Request>::options(flags, mode),
            output: marker::PhantomData,
        }
    }
}

impl<T> OpenRequest<T> {
    pub fn submission<'d, Tag>(
        &self,
        target: route::Target<'d, Tag>,
    ) -> Submission<'_, 'd, Tag, kind::Open>
    where
        Tag: route::Tag + route::Select<kind::Open>,
    {
        let path = self.path.view();
        Submission::bind(
            Request::open(
                fd::AsFd::as_fd(path.directory()),
                path.name(),
                &self.beneath,
            ),
            target.operation::<kind::Open>(),
        )
    }

    pub fn into_path(self) -> path::Confined {
        self.path
    }
}

impl OpenRequest<Dir> {
    /// # Safety
    /// `file` is the successful original native completion of this request.
    pub unsafe fn try_complete(&self, file: File) -> Result<Dir, alloc::Exhausted> {
        Dir::try_new(file.into())
    }
}
