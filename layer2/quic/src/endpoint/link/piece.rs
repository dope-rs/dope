use crate::{endpoint::link, stream};
use dope::timer;

/// received data of a stream
pub(super) struct Piece<'a, 'b> {
    pub(super) come: &'a mut stream::Come,
    pub(super) from: Source<'b>,
}

pub(super) enum Source<'b> {
    Hand(&'b mut [u8]),
    Kept,
}

impl Piece<'_, '_> {
    pub(super) fn front(&mut self) -> &mut [u8] {
        match &mut self.from {
            Source::Hand(bytes) => bytes,
            Source::Kept => self.come.front(),
        }
    }

    /// when it arrived, `None` for this pass
    pub(super) fn landed(&self) -> Option<timer::Tick> {
        match &self.from {
            Source::Hand(_) => None,
            Source::Kept => self.come.landed(),
        }
    }

    pub(super) fn is_ended(&self) -> bool {
        self.come.is_ended(match &self.from {
            Source::Hand(bytes) => bytes.len(),
            Source::Kept => 0,
        })
    }

    pub(super) fn read(&mut self, count: usize, now: timer::Tick) -> link::Took {
        let lent = match &self.from {
            Source::Hand(bytes) => Some((&**bytes, now)),
            Source::Kept => None,
        };
        self.come.take(count, lent);
        if self.come.is_over() {
            link::Took::Whole
        } else {
            link::Took::Short
        }
    }
}
