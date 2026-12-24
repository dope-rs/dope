use std::path;

/// a file that appears when the process is ready
pub struct Marker(path::PathBuf);

impl Marker {
    pub fn new(path: path::PathBuf) -> Result<Self, crate::Blocked> {
        use std::{fs::remove_file, io::ErrorKind};
        match remove_file(&path) {
            Err(cause) if cause.kind() != ErrorKind::NotFound => {
                Err(crate::Blocked { path, cause })
            }
            _ => Ok(Self(path)),
        }
    }
}

impl crate::Notify for Marker {
    type Error = crate::Blocked;

    fn ready(self) -> Result<(), crate::Blocked> {
        use std::fs::File;
        let Self(path) = self;
        match File::create_new(&path) {
            Ok(_) => Ok(()),
            Err(cause) => Err(crate::Blocked { path, cause }),
        }
    }
}
