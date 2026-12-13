use crate::io::{file, request, socket::accept};

/// The exact native request families and host flight identity being admitted.
pub trait Context {
    type Native: accept::Batch + file::File + request::Source<Self::Inputs>;
    type Inputs: request::Context;
    type Key: Copy;
}
