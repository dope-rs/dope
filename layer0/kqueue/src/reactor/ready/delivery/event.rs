use dope_sys::Errno;

/// A native readiness event borrowed from its delivery storage.
pub trait Event {
    fn filter(&self) -> i16;
    fn error(&self) -> Option<Errno>;
    fn is_eof(&self) -> bool;
    fn data(self) -> usize;
}
