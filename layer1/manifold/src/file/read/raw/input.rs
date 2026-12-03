use dope_core::io::{fs, fs::metadata, transfer};
use o3::mem::{Rejected, Return};

use crate::file::read::{self, Batch, Error, Metadata, MetadataError, Read, Request, Watch};

pub trait Input<R: Return>: Sized {
    type Result;
    const KIND: read::raw::Kind;
    /// # Safety
    /// The result is the terminal reply of this exact submitted request.
    unsafe fn complete(self, result: Self::Result) -> <Self as Request<R>>::Output
    where
        Self: Request<R>;
}

impl<R: Return> Input<R> for fs::OpenRequest {
    type Result = Result<fs::File, Error>;
    const KIND: read::raw::Kind = read::raw::Kind::Open;

    unsafe fn complete(self, result: Self::Result) -> <Self as Request<R>>::Output {
        (self, result)
    }
}

impl<R: Return> Input<R> for fs::OpenRequest<fs::Dir> {
    type Result = Result<fs::File, Error>;
    const KIND: read::raw::Kind = read::raw::Kind::Directory;

    unsafe fn complete(self, result: Self::Result) -> <Self as Request<R>>::Output {
        let result = match result {
            Ok(file) => {
                // SAFETY: this exact typed directory request owns the matching opened FD.
                unsafe { self.try_complete(file) }.map_err(Error::Allocation)
            }
            Err(cause) => Err(cause),
        };
        (self.into_path(), result)
    }
}

impl<R: Return> Input<R> for Read<R> {
    type Result = Result<transfer::Len, Error>;
    const KIND: read::raw::Kind = read::raw::Kind::Read;

    unsafe fn complete(self, result: Self::Result) -> <Self as Request<R>>::Output {
        (self, result)
    }
}

impl<R: Return> Input<R> for Watch<R> {
    type Result = Result<transfer::Len, Error>;
    const KIND: read::raw::Kind = read::raw::Kind::Watch;

    unsafe fn complete(self, result: Self::Result) -> <Self as Request<R>>::Output {
        match result {
            Ok(_) => Ok(Batch(self)),
            Err(cause) => Err(Rejected::new(self, cause)),
        }
    }
}

impl<R: Return> Input<R> for Metadata {
    type Result = Result<metadata::Value, MetadataError>;
    const KIND: read::raw::Kind = read::raw::Kind::Metadata;

    unsafe fn complete(self, result: Self::Result) -> <Self as Request<R>>::Output {
        (self.0, result)
    }
}
