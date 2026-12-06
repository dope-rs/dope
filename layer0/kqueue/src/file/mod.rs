use dope_sys::io::file;
pub(crate) use request::Request;

mod request;

#[derive(Debug)]
pub struct Options {
    flags: file::Open,
    mode: file::Mode,
}
