use std::marker::PhantomData;

use dope_core::{
    Backend,
    dope_sys::io::file::native,
    driver::schedule::ready::wake,
    io::{fs, fs::path},
};
use o3::{
    base::Either,
    buffer,
    depot::queue::indexed::fifo::resident,
    mem::{
        Rejected, Return,
        slot::{self, Left, Right},
    },
};

use crate::file::read::{
    Amount, Buffer, Details, Directory, Error, Inspect, LAST, Metadata, Observe, OpenResult, Read,
    Release, Shape, Size, Watch, sealed::active::Running,
};

pub(in crate::file::read) struct Domain<'d, R>(PhantomData<(&'d (), R)>);

impl<'d, R: Return> resident::Domain for Domain<'d, R> {
    type Shape = Shape<R>;
    type Meta = wake::Address<'d>;
    type Space = Option<Running<'d, 'd, Release<Buffer<'d>>>>;
    const LAST: u32 = LAST;
}

pub struct Batch<R: Return>(fs::Batch<R>);

impl<R: Return<Item: buffer::raw::Target>> Batch<R> {
    pub fn events(&self) -> <Backend as native::Dir>::Events<'_> {
        self.0.events()
    }

    pub fn into_read(self) -> Watch<R> {
        Read::from_payload(self.0.into_parts())
    }
}

type Route<R, P> = <P as slot::Path<Shape<R>>>::Value;
type Done<R, P> = <Route<R, P> as resident::Layout>::Output;

pub trait Input<R: Return>: Sized {
    type Output;
    type Path: slot::Path<Shape<R>, Value: resident::Layout>;
    fn prepare(self) -> <Route<R, Self::Path> as resident::Layout>::Input
    where
        R::Item: buffer::raw::Target;
    fn complete(done: Done<R, Self::Path>) -> Self::Output;
}

impl<R: Return> Input<R> for fs::OpenRequest {
    type Output = (Self, OpenResult);
    type Path = Right<Left<Left<()>>>;

    fn prepare(self) -> Self {
        self
    }

    fn complete(done: Self::Output) -> Self::Output {
        done
    }
}

impl<R: Return> Input<R> for Inspect {
    type Output = Either<(fs::OpenRequest, OpenResult), (fs::File, Size)>;
    type Path = Right<Right<Left<()>>>;

    fn prepare(self) -> fs::OpenRequest {
        self.0
    }

    fn complete(done: Self::Output) -> Self::Output {
        done
    }
}

impl<R: Return> Input<R> for fs::OpenRequest<fs::Dir> {
    type Output = (path::Confined, Result<fs::Dir, Error>);
    type Path = Right<Left<Right<()>>>;

    fn prepare(self) -> Self {
        self
    }

    fn complete((request, result): (Self, Directory)) -> Self::Output {
        let result = match result {
            Ok(dir) => dir.try_into_dir().map_err(Error::Allocation),
            Err(cause) => Err(cause),
        };
        (request.into_path(), result)
    }
}

impl<R: Return> Input<R> for Read<R> {
    type Output = (Self, Amount);
    type Path = Left<Left<()>>;

    fn prepare(self) -> fs::Read<R>
    where
        R::Item: buffer::raw::Target,
    {
        fs::Read::new(self.file, self.output, self.offset)
    }

    fn complete((input, result): (fs::Read<R>, Amount)) -> Self::Output {
        (Self::from_payload(input.into_parts()), result)
    }
}

impl<R: Return> Input<R> for Watch<R> {
    type Output = Result<Batch<R>, Rejected<Self, Error>>;
    type Path = Left<Right<()>>;

    fn prepare(self) -> Observe<R>
    where
        R::Item: buffer::raw::Target,
    {
        fs::Read::watch(self.file, self.output)
    }

    fn complete(done: Either<(Observe<R>, Error), fs::Batch<R>>) -> Self::Output {
        match done {
            Either::Left((input, cause)) => {
                Err(Rejected::new(Self::from_payload(input.into_parts()), cause))
            }
            Either::Right(batch) => Ok(Batch(batch)),
        }
    }
}

impl<R: Return> Input<R> for Metadata {
    type Output = (fs::File, Details);
    type Path = Right<Right<Right<()>>>;

    fn prepare(self) -> fs::File {
        self.0
    }

    fn complete(done: Self::Output) -> Self::Output {
        done
    }
}
