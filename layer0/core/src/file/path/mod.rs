mod error;
mod sealed;

use o3::data::bytes::{scan, text};
use std::{num, os::unix, path};

pub use error::Error;
pub use sealed::own::Own;

/// what a name may contain: any byte but slash and NUL
pub const LETTERS: u128 = scan::ALL & !(1 << b'/' | 1);

/// names between single slashes, never `.` or `..`, so it cannot leave its directory
#[derive(Clone, Copy, Debug)]
pub struct Relative<'a> {
    bytes: text::Clean<&'a [u8]>,
    width: num::NonZeroU8,
}

impl From<Relative<'_>> for Own {
    fn from(path: Relative<'_>) -> Self {
        Self::new(path.bytes, path.width)
    }
}

impl From<Relative<'_>> for std::ffi::CString {
    fn from(path: Relative<'_>) -> Self {
        spell(path.bytes, (&[][..]).into())
    }
}

/// adds the NUL to letters that are known to have none
fn spell(head: text::Clean<&[u8]>, end: text::Clean<&[u8]>) -> std::ffi::CString {
    let (head, end) = (head.part(), end.part());
    let mut letters = Vec::with_capacity(head.len() + end.len() + 1);
    letters.extend_from_slice(head);
    letters.extend_from_slice(end);
    letters.into()
}

/// why a path cannot be passed to the kernel
#[derive(Debug)]
pub enum Encode {
    Nul { position: usize },
}

/// checks one name and returns its length
const fn part<const DOTS: bool>(
    bytes: text::Clean<&[u8]>,
    offset: usize,
) -> Result<num::NonZeroU8, Error> {
    use o3::proof::outcome::Dearth;
    match bytes.bytes() {
        [b'.'] => return Err(Error::Dot { length: 1 }),
        [b'.', b'.'] => return Err(Error::Parent { offset }),
        [b'.', ..] if !DOTS => return Err(Error::Hidden { offset }),
        _ => {}
    }
    match bytes.short() {
        Ok(part) => match part.width() {
            Some(width) => Ok(width),
            None => Err(Error::Empty),
        },
        Err(Dearth { need, spare }) => Err(Error::Part {
            offset,
            length: need,
            limit: spare,
        }),
    }
}

impl<'a> Relative<'a> {
    pub fn parse(bytes: &'a [u8]) -> Result<Self, Error> {
        Self::read::<LETTERS, true>(bytes)
    }

    /// names made only of `SET`; without `DOTS` none starts with a dot
    pub fn read<const SET: u128, const DOTS: bool>(bytes: &'a [u8]) -> Result<Self, Error> {
        const { assert!(SET & !LETTERS == 0, "a letter that no name has") }
        let mut fields = text::Clean::scan::<SET>(bytes);
        loop {
            use o3::data::bytes::text::Split;
            fields = match fields.step() {
                Split::More(b'/', rest) => {
                    let (name, offset) = rest.head();
                    part::<DOTS>(name, offset)?;
                    rest
                }
                Split::More(_, rest) => {
                    let (name, offset) = rest.head();
                    let offset = offset + name.bytes().len();
                    return Err(Error::Letter { offset });
                }
                Split::Last(bytes, offset) => {
                    let name = (&bytes.view().part()[offset..]).into();
                    let width = part::<DOTS>(name, offset)?;
                    return Ok(Self { bytes, width });
                }
                Split::Nul(position) => return Err(Error::Nul { position }),
            };
        }
    }

    pub const fn as_bytes(&self) -> &'a [u8] {
        self.bytes.bytes()
    }

    /// the path with `end` appended to its last name, if that still fits a name
    pub fn ended(self, end: &[u8]) -> Option<std::ffi::CString> {
        let end = text::Clean::apart(end, b'/').ok()?;
        let more = u8::try_from(end.bytes().len()).ok()?;
        self.width.checked_add(more)?;
        Some(spell(self.bytes, end))
    }

    /// the directory and the last name
    pub fn split(self) -> (Option<Self>, Self) {
        let part = self.bytes.part();
        let (home, leaf) = part.split_at(part.len() - usize::from(self.width.get()));
        let leaf = Self {
            bytes: leaf.into(),
            ..self
        };
        (
            home.split_last().and_then(|(_slash, home)| Self::end(home)),
            leaf,
        )
    }

    fn end(part: &'a [num::NonZeroU8]) -> Option<Self> {
        let leaf = part.rsplit(|byte| byte.get() == b'/').next()?;
        let width = u8::try_from(leaf.len()).ok()?;
        Some(Self {
            bytes: part.into(),
            width: num::NonZeroU8::new(width)?,
        })
    }
}

impl Encode {
    /// converts a trusted path, wherever it leads
    pub fn name(path: &path::Path) -> Result<std::ffi::CString, Self> {
        match std::ffi::CString::new(unix::ffi::OsStrExt::as_bytes(path.as_os_str())) {
            Ok(name) => Ok(name),
            Err(cause) => Err(Self::Nul {
                position: cause.nul_position(),
            }),
        }
    }
}
