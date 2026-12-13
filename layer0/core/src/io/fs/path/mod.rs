mod error;
mod name;

use std::{num::NonZeroU8, ops::ControlFlow, os::unix, path::Path};

pub use error::Error;
pub use name::Name;
use o3::{
    alloc,
    buffer::storage::text::{Parts, Suffix, Terminated},
    mem::{Rejected, rc},
};

use crate::io::fs::{self, metadata::Metadata, open};

const MAX_COMPONENT_BYTES: usize = 255;
const _: () = assert!(MAX_COMPONENT_BYTES == u8::MAX as usize);
const EMPTY: Suffix<'static> = const {
    match Suffix::try_new(&[]) {
        Ok(value) => value,
        Err(_) => panic!("suffix"),
    }
};

#[derive(Clone, Copy)]
pub struct Component<'a> {
    bytes: Suffix<'a>,
}

pub struct Owned {
    pub(super) bytes: Box<std::ffi::CStr>,
}

#[derive(Debug)]
pub struct Relative<T: Name> {
    bytes: T::Part,
    leaf_len: NonZeroU8,
}

pub struct Confined {
    pub(super) directory: fs::Dir,
    pub(super) path: Owned,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConfineError {
    Allocation(alloc::Error),
    Retain(rc::Error),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConcatError {
    Length { length: usize, limit: usize },
    Allocation(alloc::Error),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RelativeOpenError {
    Length { length: usize, limit: usize },
    Allocation(alloc::Error),
    Retain(rc::Error),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CopyError {
    Nul { position: usize },
    Allocation(alloc::Error),
}

/// Fallible copying of a Unix path into an owned C string.
pub trait CStrExt: Sized {
    fn try_copy(path: &Path) -> Result<Self, CopyError>;
}

impl CStrExt for Box<std::ffi::CStr> {
    fn try_copy(path: &Path) -> Result<Self, CopyError> {
        let bytes = unix::ffi::OsStrExt::as_bytes(path.as_os_str());
        let base = match Terminated::try_part(bytes) {
            Ok(base) => base,
            Err(position) => return Err(CopyError::Nul { position }),
        };
        name::copy(base, EMPTY).map_err(CopyError::Allocation)
    }
}

#[derive(Clone, Copy)]
pub struct Entry<'a> {
    directory: &'a fs::Dir,
    name: &'a Owned,
}

#[derive(Clone, Copy)]
pub struct Rename<'a> {
    directory: &'a fs::Dir,
    old: &'a Owned,
    new: &'a Owned,
}

impl<'a> Component<'a> {
    pub(super) fn suffix(value: Option<Self>) -> Suffix<'a> {
        match value {
            Some(part) => part.bytes,
            None => EMPTY,
        }
    }

    pub fn parse_os(value: &'a std::ffi::OsStr) -> Result<Self, Error> {
        Self::parse_bytes(unix::ffi::OsStrExt::as_bytes(value))
    }

    pub const fn parse_bytes(bytes: &'a [u8]) -> Result<Self, Error> {
        if let Some(offset) = position(bytes, b'/') {
            return Err(Error::Nested { offset });
        }
        let part = match Terminated::try_part(bytes) {
            Ok(part) => part,
            Err(position) => return Err(Error::Nul { position }),
        };
        match component(part, 0) {
            Ok((value, _)) => Ok(value),
            Err(cause) => Err(cause),
        }
    }

    pub fn try_to_owned(self) -> Result<Owned, alloc::Error> {
        let bytes = name::copy(self.bytes.as_part(), EMPTY)?;
        Ok(Owned { bytes })
    }

    pub fn try_concat(self, suffix: Component<'_>) -> Result<Owned, ConcatError> {
        let base = self.bytes.as_part();
        let length = base.len() + suffix.bytes.as_part().len();
        if length > MAX_COMPONENT_BYTES {
            return Err(ConcatError::Length {
                length,
                limit: MAX_COMPONENT_BYTES,
            });
        }
        let bytes = name::copy(base, suffix.bytes).map_err(ConcatError::Allocation)?;
        Ok(Owned { bytes })
    }
}

const fn position(bytes: &[u8], needle: u8) -> Option<usize> {
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == needle {
            return Some(index);
        }
        index += 1;
    }
    None
}

const fn component(
    bytes: &[NonZeroU8],
    offset: usize,
) -> Result<(Component<'_>, NonZeroU8), Error> {
    match Terminated::bytes(bytes) {
        [b'.'] => return Err(Error::NoComponent { length: 1 }),
        [b'.', b'.'] => return Err(Error::Parent { offset }),
        _ => {}
    }
    let Ok(part) = Suffix::try_new(bytes) else {
        return Err(Error::Component {
            offset,
            length: bytes.len(),
            limit: MAX_COMPONENT_BYTES,
        });
    };
    match NonZeroU8::new(bytes.len() as u8) {
        Some(len) => Ok((Component { bytes: part }, len)),
        None => Err(Error::Empty),
    }
}

impl<'a> Relative<&'a [u8]> {
    pub fn parse(bytes: &'a [u8]) -> Result<Self, Error> {
        Self::validate(Parts::new(bytes))
    }

    /// Returns the first `STOP` byte before reporting path validation errors.
    pub fn parse_until<const STOP: u8>(bytes: &'a [u8]) -> ControlFlow<usize, Result<Self, Error>> {
        Self::scan(Parts::new(bytes), Some(STOP))
    }

    pub fn leaf(&self) -> &'a [u8] {
        leaf(self.bytes, self.leaf_len)
    }
}

impl Relative<Vec<u8>> {
    pub fn parse_owned(bytes: Vec<u8>) -> Result<Self, Error> {
        Self::validate(Parts::new(bytes))
    }

    pub fn leaf(&self) -> &[u8] {
        leaf(self.bytes.as_part(), self.leaf_len)
    }
}

fn leaf(bytes: &[NonZeroU8], len: NonZeroU8) -> &[u8] {
    Terminated::bytes(&bytes[bytes.len() - usize::from(len.get())..])
}

impl<T: Name> Relative<T> {
    fn validate(parts: Parts<T>) -> Result<Self, Error> {
        let ControlFlow::Continue(result) = Self::scan(parts, None) else {
            unreachable!("stop")
        };
        result
    }

    fn scan(mut parts: Parts<T>, mut stop: Option<u8>) -> ControlFlow<usize, Result<Self, Error>> {
        const SLASH: NonZeroU8 = NonZeroU8::MIN.saturating_add(b'/' - 1);
        let mut offset = 0;
        let leaf_len = loop {
            let (bytes, more) = match parts.next_part(SLASH, stop.take())? {
                Ok(next) => next,
                Err(position) => return ControlFlow::Continue(Err(Error::Nul { position })),
            };
            let len = match component(bytes, offset) {
                Ok((_, len)) => len,
                Err(cause) => return ControlFlow::Continue(Err(cause)),
            };
            if !more {
                break len;
            }
            offset += bytes.len() + 1;
        };
        let Ok(bytes) = parts.finish() else {
            unreachable!("parts")
        };
        ControlFlow::Continue(Ok(Self {
            bytes: T::store(bytes),
            leaf_len,
        }))
    }

    pub fn open(
        self,
        dir: &fs::Dir,
        suffix: Option<Component<'_>>,
        options: open::Options,
    ) -> Result<fs::OpenRequest, Rejected<Self, RelativeOpenError>> {
        let suffix = Component::suffix(suffix);
        let length = usize::from(self.leaf_len.get()) + suffix.as_part().len();
        if length > MAX_COMPONENT_BYTES {
            let cause = RelativeOpenError::Length {
                length,
                limit: MAX_COMPONENT_BYTES,
            };
            return Err(Rejected::new(self, cause));
        }
        match T::try_join(self.bytes, dir, suffix) {
            Ok((dir, name)) => Ok(fs::OpenRequest::at::<true>(dir, name, options)),
            Err(failed) => {
                let (bytes, cause) = failed.into_parts();
                Err(Rejected::new(Self { bytes, ..self }, cause))
            }
        }
    }
}

impl Owned {
    pub(crate) fn as_c_str(&self) -> &std::ffi::CStr {
        &self.bytes
    }
}

impl Confined {
    pub(in crate::io::fs) fn new(dir: fs::Dir, path: Owned) -> Self {
        Self {
            directory: dir,
            path,
        }
    }

    pub fn into_owned(self) -> Owned {
        self.path
    }
}

impl<'a> Entry<'a> {
    pub(in crate::io::fs) fn new(dir: &'a fs::Dir, name: &'a Owned) -> Self {
        Self {
            directory: dir,
            name,
        }
    }

    pub(crate) fn directory(self) -> &'a fs::Dir {
        self.directory
    }

    pub(crate) fn name(self) -> &'a std::ffi::CStr {
        self.name.as_c_str()
    }

    /// Reads this entry's metadata synchronously without following a final symlink.
    pub fn metadata(self) -> Result<Metadata, crate::Errno> {
        use std::os::fd::AsFd as _;

        use dope_sys::io::file::File as _;

        crate::Backend::metadata_at(Some(self.directory.as_fd()), self.name.as_c_str())
            .map(Metadata::new)
    }
}

impl<'a> Rename<'a> {
    pub(in crate::io::fs) fn new(dir: &'a fs::Dir, old: &'a Owned, new: &'a Owned) -> Self {
        Self {
            directory: dir,
            old,
            new,
        }
    }

    pub(crate) fn directory(self) -> &'a fs::Dir {
        self.directory
    }

    pub(crate) fn old(self) -> &'a std::ffi::CStr {
        self.old.as_c_str()
    }

    pub(crate) fn new_name(self) -> &'a std::ffi::CStr {
        self.new.as_c_str()
    }
}

const _: () = {
    assert!(std::mem::size_of::<Owned>() == 2 * std::mem::size_of::<usize>());
    assert!(std::mem::size_of::<Confined>() == 3 * std::mem::size_of::<usize>());
    assert!(std::mem::size_of::<Entry<'_>>() == 2 * std::mem::size_of::<usize>());
    assert!(std::mem::size_of::<Rename<'_>>() == 3 * std::mem::size_of::<usize>());
};
