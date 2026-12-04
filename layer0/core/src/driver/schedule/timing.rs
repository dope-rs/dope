use crate::driver::schedule::clock;

/// Driver-branded application scheduling.
///
/// Deadlines retain their original driver lifetime.
pub trait Deadline<'d> {
    fn deadline<'turn>(&self, clock: clock::Clock<'turn, 'd>) -> Option<clock::Deadline<'d>>;
}

impl<'d> Deadline<'d> for clock::Deadline<'d> {
    fn deadline<'turn>(&self, _: clock::Clock<'turn, 'd>) -> Option<clock::Deadline<'d>> {
        Some(*self)
    }
}
