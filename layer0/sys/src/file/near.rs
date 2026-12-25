use crate::kernel;

/// a name for a moment, which nobody guesses
pub struct Near(std::ffi::CString);

impl Near {
    /// so begins the name of a file that has no other yet
    const HEAD: &[u8] = b".dope-stage-";

    pub fn new() -> Result<Self, kernel::Error> {
        use crate::System;
        use std::num::NonZeroU8;
        let mut random = [0; 24];
        System::fill(&mut random)?;
        let letters = random.map(|byte| b'a' + byte % 26);
        let name = Self::HEAD.iter().copied().chain(letters);
        let name: Vec<_> = name.filter_map(NonZeroU8::new).collect();
        Ok(Self(name.into()))
    }

    /// whether a path ends with such a name
    pub fn ends(path: &std::ffi::CStr) -> bool {
        let name = path.to_bytes().rsplit(|&byte| byte == b'/').next();
        name.is_some_and(|name| name.starts_with(Self::HEAD))
    }
}

impl From<Near> for std::ffi::CString {
    fn from(near: Near) -> Self {
        near.0
    }
}
