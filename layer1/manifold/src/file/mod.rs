mod locked;
pub mod read;

use dope_core::{
    Errno,
    dope_sys::io::file::Kind,
    io::fs::metadata,
};
pub use locked::Locked;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LockError {
    Lock(Errno),
    Metadata(Errno),
    NotRegular(Kind),
    Length(metadata::Negative),
}
