use dope_sys::io::file;

#[derive(Debug)]
pub struct Options {
    pub(crate) flags: file::Open,
    pub(crate) mode: file::Mode,
}

impl Options {
    pub fn beneath<const NO_SYMLINKS: bool>(flags: file::Open, mode: file::Mode) -> Self {
        let flags = if NO_SYMLINKS {
            flags.difference(file::Open::NO_FOLLOW) | file::Open::from_raw(libc::O_NOFOLLOW_ANY)
        } else {
            flags
        };
        Self { flags, mode }
    }
}
