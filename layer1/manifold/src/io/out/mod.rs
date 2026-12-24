use crate::io;
use dope::queue;
use o3::data::bytes;

pub(super) mod aside;
pub(super) mod gone;

/// where the bytes of a turn go
///
/// ```
/// use dope_manifold::io;
///
/// fn echo<'w, L, O: io::Out<'w, L>>(io: &mut io::Io<'w, '_, O>) -> io::Step {
///     let bytes = io.input.bytes();
///     let count = bytes.len();
///     if io.out.near(count).put(bytes).is_err() {
///         return io.out.tide().full();
///     }
///     io.input.take(count);
///     io::Step::Rest
/// }
/// ```
pub trait Out<'w, L> {
    /// free bytes; what is cut from them is sent
    fn space(&mut self) -> queue::Space<'_>;
    /// a place for at most `most` bytes, directly in the packet if it fits
    fn near(&mut self, most: usize) -> queue::Space<'_>;
    /// asks for the whole page where the free bytes of its first piece are too few; `Full`: there are no more
    fn widen(&mut self, _: &io::Seen<'_, '_>) -> Result<(), queue::Full> {
        Err(queue::Full)
    }
    /// what does not go stays in `text`
    fn send(&mut self, text: io::Text<'_, 'w, L>) -> Result<(), io::Step>;
    /// `HEAD` bytes, and behind them as much of `rest` as fits, at most `most`
    fn frame<const HEAD: usize>(
        &mut self,
        rest: &mut bytes::Rest<L>,
        most: usize,
    ) -> Result<(&mut [u8; HEAD], usize), queue::Full>;
    fn tide(&mut self) -> io::Tide;
    /// nothing goes out after this turn
    fn fin(&mut self);
}
