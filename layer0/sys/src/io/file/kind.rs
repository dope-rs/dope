/// Native file kind observed from descriptor metadata.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Kind(u32);

impl Kind {
    /// Uses the native entry's kind without a second metadata operation.
    /// An absent or unrecognized hint still requires descriptor-relative metadata.
    pub const fn from_dirent(value: u8) -> Option<Self> {
        match value {
            libc::DT_BLK
            | libc::DT_CHR
            | libc::DT_DIR
            | libc::DT_FIFO
            | libc::DT_LNK
            | libc::DT_REG
            | libc::DT_SOCK => Some(Self((value as u32) << 12)),
            _ => None,
        }
    }

    pub const fn from_mode(mode: u32) -> Self {
        Self(mode & libc::S_IFMT as u32)
    }

    /// Whether this kind is one regular file.
    pub const fn is_regular(self) -> bool {
        self.0 == libc::S_IFREG as u32
    }

    pub const fn is_dir(self) -> bool {
        self.0 == libc::S_IFDIR as u32
    }

    pub const fn is_symlink(self) -> bool {
        self.0 == libc::S_IFLNK as u32
    }
}
