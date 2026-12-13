use std::os::fd;

use crate::{reactor::retry, table::change::Id as _};
use dope_sys::{Errno, io::socket};

use crate::output::File;

pub struct Pending<C: retry::Context> {
    pub(super) target: C::Key,
    pub(super) record: Record<C>,
}

impl<C: retry::Context> retry::Entry for Pending<C> {
    type Target = C::Key;
    type Record = Record<C>;
    type File = File<C>;

    fn target(&self) -> Self::Target {
        self.target
    }

    fn fd(&self) -> fd::RawFd {
        self.record.file.fd()
    }

    fn file(record: &Self::Record) -> Self::File {
        record.file
    }

    fn into_parts(self) -> (Self::Target, Self::Record) {
        (self.target, self.record)
    }

    fn from_parts(target: Self::Target, record: Self::Record) -> Self {
        Self { target, record }
    }
}

impl<C: retry::Context> Pending<C> {
    pub(super) fn rejected<E: retry::Complete<C>>(self, errno: Errno) -> E {
        match &self.record.kind {
            Kind::Data(_) => E::sent(self.target, C::sent(Err(errno))),
            Kind::Connect => E::connected(self.target, C::connected(Err(errno))),
        }
    }
}

pub struct Record<C: retry::Context> {
    pub(super) file: File<C>,
    pub(super) kind: Kind<C>,
}

pub(super) enum Kind<C: retry::Context> {
    Data(socket::Pending<C::Extent, C::Hold>),
    Connect,
}
