use dope_core::{
    dope_sys::io::file::Kind,
    io::{fs, fs::path, transfer},
};
use o3::mem::{Rejected, Return};

use crate::file::read::{self, Batch, Error, Inspect, Meta, Metadata, MetadataError, Read, Watch};

pub trait Input<R: Return>: Sized {
    type Output;
    type Result;
    const KIND: read::raw::Kind;
    /// # Safety
    /// The result is the terminal reply of this exact submitted request.
    unsafe fn complete(self, result: Self::Result) -> Self::Output;
}

impl<R: Return> Input<R> for fs::raw::OpenRequest {
    type Output = (Self, Self::Result);
    type Result = Result<fs::File, Error>;
    const KIND: read::raw::Kind = read::raw::Kind::Open;

    unsafe fn complete(self, result: Self::Result) -> Self::Output {
        (self, result)
    }
}

impl<R: Return> Input<R> for Inspect {
    type Output = (fs::raw::OpenRequest, Self::Result);
    type Result = Result<fs::File, Error>;
    const KIND: read::raw::Kind = read::raw::Kind::Inspect;

    unsafe fn complete(self, result: Self::Result) -> Self::Output {
        (self.0, result)
    }
}

impl<R: Return> Input<R> for fs::raw::OpenRequest<fs::Dir> {
    type Output = (path::Confined, Result<fs::Dir, Error>);
    type Result = Result<fs::File, Error>;
    const KIND: read::raw::Kind = read::raw::Kind::Open;

    unsafe fn complete(self, result: Self::Result) -> Self::Output {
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
    type Output = (Self, Self::Result);
    type Result = Result<transfer::Len, Error>;
    const KIND: read::raw::Kind = read::raw::Kind::Read;

    unsafe fn complete(self, result: Self::Result) -> Self::Output {
        (self, result)
    }
}

impl<R: Return> Input<R> for Watch<R> {
    type Output = Result<Batch<R>, Rejected<Self, Error>>;
    type Result = Result<transfer::Len, Error>;
    const KIND: read::raw::Kind = read::raw::Kind::Watch;

    unsafe fn complete(self, result: Self::Result) -> Self::Output {
        match result {
            Ok(_) => Ok(Batch(self)),
            Err(cause) => Err(Rejected::new(self, cause)),
        }
    }
}

impl<R: Return> Input<R> for Metadata {
    type Output = (fs::File, Self::Result);
    type Result = Result<Meta, MetadataError>;
    const KIND: read::raw::Kind = read::raw::Kind::Metadata;

    unsafe fn complete(self, result: Self::Result) -> Self::Output {
        (self.0, result)
    }
}

#[repr(transparent)]
pub(super) struct Stat(pub(super) fs::File);

impl<R: Return> Input<R> for Stat {
    type Output = (fs::File, Self::Result);
    type Result = Result<(Kind, fs::Len), MetadataError>;
    const KIND: read::raw::Kind = read::raw::Kind::Stat;

    unsafe fn complete(self, result: Self::Result) -> Self::Output {
        (self.0, result)
    }
}
