use dope_sys::file;

/// a name in a folder, and what lies under it
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry {
    pub name: std::ffi::OsString,
    pub kind: file::Kind,
}
