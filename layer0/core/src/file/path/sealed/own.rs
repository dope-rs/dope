use crate::file::path;
use o3::data::bytes::text;
use std::num;

const HERE: usize = 61;

/// an owned relative path, stored inline when short
///
/// ```
/// use dope::file::path::{Own, Relative};
/// let name = Own::from(Relative::parse(b"css/site.css").expect("a path"));
/// let packed = name.lend().ended(b".br").expect("still one name");
/// assert_eq!(packed.lend().as_bytes(), b"css/site.css.br");
/// ```
#[derive(Clone, Debug)]
pub struct Own(Letters);

/// NUL-free letters and the length of the last name
#[derive(Clone, Debug)]
enum Letters {
    Here([u8; HERE], u8, num::NonZeroU8),
    Far(Box<[u8]>, num::NonZeroU8),
}

impl Own {
    pub(in crate::file::path) fn new(text: text::Clean<&[u8]>, width: num::NonZeroU8) -> Self {
        let text = text.bytes();
        let size = text.len();
        if size > HERE {
            return Self(Letters::Far(text.into(), width));
        }
        let mut own = Self(Letters::Here([0; HERE], size as u8, width));
        if let Letters::Here(here, ..) = &mut own.0 {
            here[..size].copy_from_slice(text);
        }
        own
    }

    pub fn lend(&self) -> path::Relative<'_> {
        let (letters, width) = match &self.0 {
            Letters::Here(text, size, width) => (&text[..usize::from(*size)], width),
            Letters::Far(text, width) => (&**text, width),
        };
        // SAFETY: `new` stores only NUL-free letters, and `NonZeroU8` has the layout of `u8`
        let letters = unsafe {
            use std::ptr::from_ref;
            &*(from_ref(letters) as *const [num::NonZeroU8])
        };
        path::Relative {
            bytes: letters.into(),
            width: *width,
        }
    }
}

const _: () = assert!(size_of::<Own>() == 64 && size_of::<Option<Own>>() == 64);
