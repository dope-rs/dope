use crate::file::pipe;
use dope_manifold::io;

/// the room for one message
pub struct Room<'a, 't> {
    pub(super) out: &'a mut pipe::Out,
    pub(super) seen: &'t io::Seen<'t, 't>,
}

impl Room<'_, '_> {
    /// a socket or a file gets it with the next [`room`](pipe::Out::room)
    pub fn fill(self, bytes: Vec<u8>) {
        self.out.start(bytes, self.seen);
    }
}
