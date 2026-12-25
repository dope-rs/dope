use dope::file::path;

/// a path below a folder: a text, which is read here, or one that was read before
///
/// ```
/// use dope::file::path::Relative;
/// use dope_fiber::file::Name;
///
/// assert!("2026/12.log".name().is_ok());
/// assert!(Relative::parse(b"2026/12.log").expect("a path").name().is_ok());
/// for out in ["", ".", "..", "/etc/passwd", "2026/../../secret", "2026//12.log"] {
///     assert!(out.name().is_err(), "{out}");
/// }
/// ```
pub trait Name {
    fn name(&self) -> Result<path::Relative<'_>, path::Error>;
}

impl<S: AsRef<std::ffi::OsStr> + ?Sized> Name for &S {
    fn name(&self) -> Result<path::Relative<'_>, path::Error> {
        use std::os::unix::ffi::OsStrExt as _;
        path::Relative::parse(self.as_ref().as_bytes())
    }
}

impl Name for path::Relative<'_> {
    fn name(&self) -> Result<path::Relative<'_>, path::Error> {
        Ok(*self)
    }
}
