use crate::io;

/// the output of a turn before its size is known
///
/// ```
/// use dope_manifold::io::{Io, Room as _};
///
/// fn echo<'d, I: Io<'d, Peer = ()>>(mut io: I) {
///     let (mut input, room) = io.parts(());
///     let count = input.bytes().len();
///     if let Some(bytes) = input.take(count) {
///         let _ = room.near(count).put(bytes);
///     }
/// }
/// ```
pub trait Room<'r>: Sized {
    type Brand;

    /// a place for at most `most` bytes, directly in the packet if it fits
    fn near(self, most: usize) -> io::Space<'r, Self::Brand>;
    fn space(self) -> io::Space<'r, Self::Brand>;
}
