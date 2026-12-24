use std::{error, fmt, io, path};

/// a file that cannot be written
#[derive(Debug)]
pub struct Blocked {
    pub path: path::PathBuf,
    pub cause: io::Error,
}

impl fmt::Display for Blocked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cannot write {}: {}", self.path.display(), self.cause)
    }
}

impl error::Error for Blocked {}
