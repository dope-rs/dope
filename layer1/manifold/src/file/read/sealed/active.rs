use dope_core::{
    dope_sys::{
        engine::admit,
        io::reactor::event::{Report, kind},
    },
    driver::{self, life::finish, result::SubmitCause, route::Identity},
    io::fs,
};
use o3::{
    base::{Either, num::Epoch},
    buffer,
    depot::queue::indexed::fifo::resident::{Loan, Select},
    mem::{Rejected, Return},
};

use crate::file::read::{
    Amount, Details, Directory, Domain, Error, Events, LAST, MetadataError, Notice, Observe,
    OpenResult, Shape, Size, Stat,
};

type Grant<'p, 'd, R, I, O, N = ()> = Loan<'p, Domain<'d, R>, I, O, N>;
type Request<'p, 'd, R> = Select<'p, Domain<'d, R>, Shape<R>>;
type Open<'d, G> = fs::Pending<'d, G, kind::Open>;
type Transfer<'d, G> = fs::Pending<'d, G, kind::Read>;
type Inspect<'d, G> = fs::Pending<'d, fs::Inspect<G>, kind::Sync>;

pub(in crate::file::read) enum Active<'p, 'd, R: Return> {
    Open(Open<'d, Grant<'p, 'd, R, fs::OpenRequest, OpenResult>>),
    Directory(Open<'d, Grant<'p, 'd, R, fs::OpenRequest<fs::Dir>, Directory>>),
    Inspect(Open<'d, Grant<'p, 'd, R, fs::OpenRequest, OpenResult, Stat>>),
    Read(Transfer<'d, Grant<'p, 'd, R, fs::Read<R>, Amount>>),
    Watch(Transfer<'d, Grant<'p, 'd, R, Observe<R>, Error, Events<R>>>),
    Metadata(Inspect<'d, Grant<'p, 'd, R, fs::File, Details>>),
    Stat(Inspect<'d, Grant<'p, 'd, R, fs::File, Size>>),
}

pub(in crate::file::read) struct Running<'p, 'd, R: Return> {
    pub(in crate::file::read) flight: Active<'p, 'd, R>,
    pub(in crate::file::read) stopping: bool,
}

pub(in crate::file::read) enum Refused<'d> {
    Full,
    Failed(Notice<'d>),
}

trait Failure {
    fn fail(cause: Error) -> Self;
}

impl Failure for Error {
    fn fail(cause: Error) -> Self {
        cause
    }
}

impl<T> Failure for Result<T, Error> {
    fn fail(cause: Error) -> Self {
        Err(cause)
    }
}

impl<T> Failure for Result<T, MetadataError> {
    fn fail(cause: Error) -> Self {
        Err(MetadataError::Operation(cause))
    }
}

fn refused<'d, R: Return, I, O: Failure, N>(
    rejected: Rejected<Grant<'_, 'd, R, I, O, N>, impl Into<Error>>,
) -> Refused<'d> {
    let (grant, cause) = rejected.into_parts();
    let error = cause.into();
    if let Error::Submission(cause) = error
        && matches!(cause.cause(), SubmitCause::Full)
    {
        grant.retry();
        Refused::Full
    } else {
        Refused::Failed(grant.complete(O::fail(error)))
    }
}

impl<'p, 'd, R: Return<Item: buffer::raw::Target>> Active<'p, 'd, R> {
    pub(in crate::file::read) fn submit<'i, ID: Identity>(
        request: Request<'p, 'd, R>,
        submit: fs::Submit<'_, 'i, 'd, ID>,
        pool: &fs::Scratch,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, Refused<'d>>
    where
        'p: 'i,
        R: 'i,
    {
        let index = request.index::<LAST>();
        let target = driver
            .driver_ref()
            .targets::<ID>()
            .bind(index.into(), Epoch::INITIAL);
        match request.split() {
            Either::Left(io) => match io.split() {
                Either::Left(read) => submit
                    .try_read_at(driver, read.loan(), target)
                    .map(Self::Read)
                    .map_err(refused),
                Either::Right(watch) => submit
                    .try_watch(driver, watch.loan(), target)
                    .map(Self::Watch)
                    .map_err(refused),
            },
            Either::Right(file) => match file.split() {
                Either::Left(open) => match open.split() {
                    Either::Left(file) => submit
                        .try_open(driver, file.loan(), target)
                        .map(Self::Open)
                        .map_err(refused),
                    Either::Right(dir) => submit
                        .try_open(driver, dir.loan(), target)
                        .map(Self::Directory)
                        .map_err(refused),
                },
                Either::Right(info) => match info.split() {
                    Either::Left(check) => match check.loan() {
                        Either::Left(open) => submit
                            .try_open(driver, open, target)
                            .map(Self::Inspect)
                            .map_err(refused),
                        Either::Right(stat) => submit
                            .try_metadata(driver, stat, target, pool)
                            .map(Self::Stat)
                            .map_err(refused),
                    },
                    Either::Right(meta) => submit
                        .try_metadata(driver, meta.loan(), target, pool)
                        .map(Self::Metadata)
                        .map_err(refused),
                },
            },
        }
    }

    pub(in crate::file::read) fn fail(request: Request<'p, 'd, R>, cause: Error) -> Notice<'d> {
        match request.split() {
            Either::Left(io) => match io.split() {
                Either::Left(read) => read.loan().complete(Err(cause)),
                Either::Right(watch) => watch.loan().complete(cause),
            },
            Either::Right(file) => match file.split() {
                Either::Left(open) => match open.split() {
                    Either::Left(file) => file.loan().complete(Err(cause)),
                    Either::Right(dir) => dir.loan().complete(Err(cause)),
                },
                Either::Right(info) => match info.split() {
                    Either::Left(check) => match check.loan() {
                        Either::Left(open) => open.complete(Err(cause)),
                        Either::Right(stat) => stat.complete(Err(MetadataError::Operation(cause))),
                    },
                    Either::Right(meta) => {
                        meta.loan().complete(Err(MetadataError::Operation(cause)))
                    }
                },
            },
        }
    }

    pub(in crate::file::read) fn stop(
        &self,
        driver: &mut driver::Local<'d>,
    ) -> Result<admit::Cancelled, admit::Error<crate::CancelReject>> {
        match self {
            Self::Open(op) => op.try_cancel(driver),
            Self::Directory(op) => op.try_cancel(driver),
            Self::Inspect(op) => op.try_cancel(driver),
            Self::Read(op) => op.try_cancel(driver),
            Self::Watch(op) => op.try_cancel(driver),
            Self::Metadata(op) => op.try_cancel(driver),
            Self::Stat(op) => op.try_cancel(driver),
        }
    }

    pub(in crate::file::read) fn retire(
        self,
        finish: &finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
        pool: &fs::Scratch,
    ) -> Notice<'d> {
        let cause = Error::Shutdown;
        match self {
            Self::Open(op) => op.finish(finish).complete(Err(cause)),
            Self::Directory(op) => op.finish(finish).complete(Err(cause)),
            Self::Inspect(op) => op.finish(finish).complete(Err(cause)),
            Self::Read(op) => op.finish(finish).complete(Err(cause)),
            Self::Watch(op) => op.finish(finish).complete(cause),
            Self::Metadata(op) => op
                .finish(finish)
                .release(pool)
                .complete(Err(MetadataError::Operation(cause))),
            Self::Stat(op) => op
                .finish(finish)
                .release(pool)
                .complete(Err(MetadataError::Operation(cause))),
        }
    }
}
