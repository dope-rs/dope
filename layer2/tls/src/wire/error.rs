use dope_manifold::io;

/// why a turn failed; a server keeps the TLS cause in the connection to keep this small
#[derive(Debug)]
pub enum Error<E, C> {
    Tls(C),
    Protocol(E),
}

impl<E, C> Error<E, C> {
    pub(crate) fn above(cause: io::Cause<Self>) -> io::Cause<E> {
        match cause {
            io::Cause::Protocol(Self::Protocol(error)) => io::Cause::Protocol(error),
            other => other.below(),
        }
    }
}
